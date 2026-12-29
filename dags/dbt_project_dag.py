from __future__ import annotations

import json
import os
import re
import shlex
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator


DBT_PROJECT_DIR = Path(
    os.environ.get(
        "DBT_PROJECT_DIR",
        str(Path(__file__).resolve().parents[1]),
    )
).expanduser()
DBT_PYTHON = DBT_PROJECT_DIR / "venv" / "Scripts" / "python.exe"
DBT_EXECUTABLE = DBT_PROJECT_DIR / "venv" / "Scripts" / "dbt.exe"
DBT_PYTHON_RELATIVE = DBT_PYTHON.relative_to(DBT_PROJECT_DIR)
DBT_EXECUTABLE_RELATIVE = DBT_EXECUTABLE.relative_to(DBT_PROJECT_DIR)
MANIFEST_PATH = DBT_PROJECT_DIR / "target" / "manifest.json"

container_mode = os.environ.get("DBT_IN_DOCKER") == "1"
for required_path in (() if container_mode else (DBT_PYTHON, DBT_EXECUTABLE)) + (MANIFEST_PATH,):
    if not required_path.is_file():
        raise FileNotFoundError(f"Required dbt file not found: {required_path}")

with MANIFEST_PATH.open(encoding="utf-8") as manifest_file:
    manifest = json.load(manifest_file)

models = {
    unique_id: node
    for unique_id, node in manifest.get("nodes", {}).items()
    if node.get("resource_type") == "model"
    and node.get("config", {}).get("enabled", True)
}

executable_models = {
    unique_id: node
    for unique_id, node in models.items()
    if node.get("config", {}).get("materialized") != "ephemeral"
}
if not executable_models:
    raise ValueError(f"No executable dbt models found in {MANIFEST_PATH}")


def make_task_id(model_name: str) -> str:
    safe_name = re.sub(r"[^A-Za-z0-9_.-]+", "_", model_name)
    return f"dbt_{safe_name}"


def executable_upstream_models(unique_id: str) -> set[str]:
    upstream = set()
    pending = list(models[unique_id].get("depends_on", {}).get("nodes", []))
    visited = set()

    while pending:
        dependency_id = pending.pop()
        if dependency_id in visited:
            continue
        visited.add(dependency_id)

        dependency = models.get(dependency_id)
        if dependency is None:
            continue

        if dependency.get("config", {}).get("materialized") == "ephemeral":
            pending.extend(dependency.get("depends_on", {}).get("nodes", []))
        elif dependency_id in executable_models:
            upstream.add(dependency_id)

    return upstream


with DAG(
    dag_id="my_dbt_project_dbt",
    description="Build local dbt models in dependency order",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["dbt", "local"],
) as dag:
    tasks = {}
    task_ids = {}

    for unique_id, node in executable_models.items():
        fqn = node.get("fqn")
        if not fqn:
            raise ValueError(f"dbt model {unique_id} has no FQN in {MANIFEST_PATH}")

        selector = "fqn:" + ".".join(fqn)
        command = " ".join(
            (
                f"cd {shlex.quote(str(DBT_PROJECT_DIR))} &&",
                shlex.quote(str(DBT_PYTHON_RELATIVE)),
                "-m dotenv run --",
                shlex.quote(str(DBT_EXECUTABLE_RELATIVE)),
                "build --project-dir . --profiles-dir . --select",
                shlex.quote(selector),
            )
        )
        task_id = make_task_id(node["name"])
        if container_mode:
            command = (
                f"cd {shlex.quote(str(DBT_PROJECT_DIR))} && "
                f"dbt build --select {shlex.quote(selector)} "
                f"--target-path target/{shlex.quote(task_id)}"
            )
        if task_id in task_ids:
            raise ValueError(
                f"dbt models {task_ids[task_id]} and {unique_id} produce "
                f"the same Airflow task ID: {task_id}"
            )
        task_ids[task_id] = unique_id
        tasks[unique_id] = BashOperator(
            task_id=task_id,
            bash_command=command,
        )

    for unique_id in tasks:
        for dependency_id in executable_upstream_models(unique_id):
            tasks[dependency_id] >> tasks[unique_id]
