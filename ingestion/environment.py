"""Explicit environment routing for the workstation and Compose."""
import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys

from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[1]
DATABASES = {"dev": "postgres", "uat": "dbt_uat", "prod": "dbt_prod"}
PORTS = {"dev": "8080", "uat": "8081", "prod": "8082"}
NAME = os.getenv("PIPELINE_ENV", "dev")
if NAME not in DATABASES:
    raise ValueError("PIPELINE_ENV must be dev, uat or prod")
DATABASE = DATABASES[NAME]
if NAME != "dev" and os.getenv("DBT_DATABASE") != DATABASE:
    raise ValueError("Select the environment through ingestion.environment")
LOCAL = ROOT if NAME == "dev" else ROOT / "runtime" / NAME
DOCKER = os.getenv("DBT_IN_DOCKER") == "1"
DATA = Path("/opt/airflow/data") if DOCKER else LOCAL / "data"


def settings(name, env_file):
    if not env_file.is_file():
        raise SystemExit(f"Missing settings file: {env_file}")
    values = dotenv_values(env_file, interpolate=False)
    if any(not values.get(k) for k in ("DBT_MY_USER", "DBT_MY_PASSWORD", "DBT_MY_SCHEMA")):
        raise SystemExit("Missing database user, password or schema")
    if name == "dev" and values["DBT_MY_USER"] in ("dbt_uat", "dbt_prod"):
        raise SystemExit("Wrong login for DEV")
    if name != "dev" and values["DBT_MY_USER"] != DATABASES[name]:
        raise SystemExit("Non-DEV login must match its dedicated database name")
    env = {k: v for k, v in os.environ.items() if not k.startswith(
        ("DBT_", "SMTP_", "ALERT_", "COMPOSE_", "PIPELINE_", "BRONZE_ROOT", "RECOVERY_DBT_TARGET"))}
    env.update({k: v for k, v in values.items() if v is not None and
                (k in ("DBT_MY_USER", "DBT_MY_PASSWORD", "DBT_MY_SCHEMA") or k.startswith(("ALERT_", "SMTP_")))})
    base = "." if name == "dev" else f"./runtime/{name}"
    folder = ROOT / base
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env.update(PIPELINE_ENV=name, PIPELINE_BASE=base, PIPELINE_PORT=PORTS[name],
               DBT_DATABASE=DATABASES[name], DBT_WAREHOUSE=(folder / "data/warehouse.duckdb").as_posix(),
               DBT_PROFILES_DIR=str(ROOT), DBT_TARGET_PATH=str(folder / "target"),
               DBT_LOG_PATH=str(folder / "logs"), COMPOSE_DISABLE_ENV_FILE="1")
    return env


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("name", choices=DATABASES)
    parser.add_argument("--env-file", type=Path)
    parser.add_argument("command", choices=["compose", "dbt", "bronze", "build_marts", "quality",
                                          "catalog", "backup", "recovery", "serving", "create_powerbi", "validate_catalog"])
    parser.add_argument("args", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    file = args.env_file or ROOT / (".env" if args.name == "dev" else f".env.{args.name}")
    env = settings(args.name, file)
    if args.command != "validate_catalog":
        (ROOT / env["PIPELINE_BASE"] / "data").mkdir(parents=True, exist_ok=True)
    if args.command == "compose":
        project = "pipeline-lab-dev" if args.name == "dev" else f"pipeline-lab-{args.name}"
        cmd = ["docker", "compose", "--env-file", str(file.resolve()), "-p", project]
    elif args.command == "dbt":
        dbt = shutil.which("dbt", path=str(Path(sys.executable).parent))
        if not dbt:
            parser.error("Install dbt in the active virtual environment")
        cmd = [dbt]
    else:
        cmd = [sys.executable, "-m", "ingestion." + args.command]
    print(f"{args.name}: PostgreSQL {DATABASES[args.name]}, Airflow localhost:{PORTS[args.name]}", flush=True)
    raise SystemExit(subprocess.call([*cmd, *args.args], env=env, cwd=ROOT))


if __name__ == "__main__":
    main()
