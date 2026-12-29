"""One PostgreSQL snapshot, one DuckDB writer at a time."""
from datetime import timedelta

import pendulum
from airflow.sdk import DAG, Param
from airflow.providers.standard.operators.bash import BashOperator


def record_task(context, state):
    """Emit a terminal task event without accessing the Airflow metadata database."""
    import logging
    import os
    import subprocess
    from datetime import datetime, timezone

    try:
        task = context["task_instance"]
        now = datetime.now(timezone.utc)
        started = getattr(task, "start_date", None) or now
        ended = getattr(task, "end_date", None) or now
        run_start = getattr(context.get("dag_run"), "start_date", None) or started
        subprocess.run([
            "/home/airflow/dbt-env/bin/python", "-m", "ingestion.monitoring",
            "--event", task.dag_id, task.run_id, task.task_id, state,
            started.isoformat(), ended.isoformat(), run_start.isoformat(),
        ], cwd=os.environ["DBT_PROJECT_DIR"], timeout=25, check=True)
    except Exception:
        logging.exception("Monitoring event failed. Reimport Airflow history to reconcile.")


def report_success(context):
    record_task(context, "success")


def report_failure(context):
    """Queue one event after a reporting task has exhausted its retries."""
    import json
    from pathlib import Path
    from uuid import uuid4

    task = context["task_instance"]
    folder = Path("/opt/airflow/data/alerts/incoming")
    folder.mkdir(parents=True, exist_ok=True)
    temp = folder / (uuid4().hex + ".tmp")
    temp.write_text(json.dumps({"dag": task.dag_id, "task": task.task_id, "run": task.run_id}), encoding="utf-8")
    temp.replace(temp.with_suffix(".json"))
    if task.dag_id not in {"backup_warehouse", "restore_warehouse", "validate_restore"}:
        record_task(context, "failed")


with DAG(
    dag_id="daily_duckdb_reports",
    description="Export PostgreSQL, build DuckDB tables and reconcile daily totals",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Jakarta"),
    schedule="0 7 * * *",
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={"on_success_callback": report_success, "on_failure_callback": report_failure, "retries": 1, "retry_delay": timedelta(minutes=1),
                  "execution_timeout": timedelta(minutes=30)},
    tags=["postgres", "duckdb", "reporting"],
) as dag:
    extract = BashOperator(
        task_id="export_parquet",
        bash_command='cd "$DBT_PROJECT_DIR" && exec /home/airflow/dbt-env/bin/python -m ingestion.bronze',
        do_xcom_push=True,
    )
    previous = extract
    for stage in ("bronze", "silver", "gold", "reconcile"):
        task = BashOperator(
            task_id=stage,
            bash_command=(
                'cd "$DBT_PROJECT_DIR" && exec /home/airflow/dbt-env/bin/python '
                f'-m ingestion.build_marts --stage {stage} --date "$SNAPSHOT_DATE"'
            ),
            env={"SNAPSHOT_DATE": "{{ ti.xcom_pull(task_ids='export_parquet') }}"},
            append_env=True,
            do_xcom_push=False,
        )
        previous >> task
        previous = task

    publish = BashOperator(
        task_id="publish_gold",
        bash_command=(
            'cd "$DBT_PROJECT_DIR" && exec /home/airflow/dbt-env/bin/python '
            '-m ingestion.serving --date "$SNAPSHOT_DATE"'
        ),
        env={"SNAPSHOT_DATE": "{{ ti.xcom_pull(task_ids='export_parquet') }}"},
        append_env=True,
        do_xcom_push=False,
    )
    previous >> publish


# Historical files only. Live restoration is a separate local CLI action.
with DAG(
    dag_id="backfill_duckdb_reports",
    description="Validate an inclusive date range in isolated DuckDB files",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Jakarta"),
    catchup=False,
    max_active_runs=1,
    params={
        "start_date": Param(type="string", format="date", description="First available Parquet date"),
        "end_date": Param(type="string", format="date", description="Last date, inclusive"),
    },
    tags=["duckdb", "recovery"],
) as backfill_dag:
    BashOperator(
        task_id="rebuild_snapshots",
        bash_command=(
            'cd "$DBT_PROJECT_DIR" && exec /home/airflow/dbt-env/bin/python '
            '-m ingestion.recovery --start "$START_DAY" --end "$END_DAY"'
        ),
        env={"START_DAY": "{{ params.start_date }}", "END_DAY": "{{ params.end_date }}"},
        append_env=True,
        retries=1,
        retry_delay=timedelta(minutes=1),
        on_success_callback=report_success,
        on_failure_callback=report_failure,
        do_xcom_push=False,
    )


# Separate from the daily build so a failed publication cannot skip the next backup.
with DAG(
    dag_id="backup_warehouse",
    description="Verify local PostgreSQL, DuckDB and Parquet backups with 14-day retention",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Jakarta"),
    schedule="0 2 * * *",
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["backup", "recovery"],
) as backup_dag:
    BashOperator(
        task_id="create_verified_backup",
        bash_command=(
            'cd "$DBT_PROJECT_DIR" && exec /home/airflow/dbt-env/bin/python '
            '-m ingestion.backup --create --retention-days 14'
        ),
        retries=1,
        retry_delay=timedelta(minutes=5),
        execution_timeout=timedelta(hours=2),
        on_failure_callback=report_failure,
        do_xcom_push=False,
    )


# Pass user input through environment variables, never interpolate it into shell code.
recovery_options = dict(
    schedule=None, catchup=False, max_active_runs=1, is_paused_upon_creation=False,
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Jakarta"),
    tags=["recovery"],
)
recovery_task = dict(
    append_env=True, retries=0, execution_timeout=timedelta(hours=2),
    on_failure_callback=report_failure,
)
restore_pattern = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}_[0-9]{6}_[a-f0-9]{12}_[a-f0-9]{12}$"
validate_command = """
set -eu
cd "$DBT_PROJECT_DIR"
set -- --validate-restore "$RESTORE_ID"
if [ "$CHECK_PG" = true ]; then set -- "$@" --check-database; fi
exec /home/airflow/dbt-env/bin/python -m ingestion.backup "$@"
"""

with DAG(
    dag_id="restore_warehouse",
    description="Restore a trusted local backup into a separate folder and validate it",
    params={
        "backup_date": Param(type="string", format="date", description="Backup date in Jakarta (latest that day)"),
        "restore_postgres": Param(False, type="boolean", description="DEV only: create a new recovery database"),
    },
    **recovery_options,
) as restore_dag:
    restore_files = BashOperator(
        task_id="restore_isolated",
        env={"BACKUP_DATE": "{{ params.backup_date }}", "LOAD_PG": "{{ params.restore_postgres | lower }}"},
        bash_command="""
set -eu
cd "$DBT_PROJECT_DIR"
set -- --restore "$BACKUP_DATE"
if [ "$LOAD_PG" = true ]; then set -- "$@" --new-database; fi
exec /home/airflow/dbt-env/bin/python -m ingestion.backup "$@"
""",
        do_xcom_push=True,
        **recovery_task,
    )
    restore_files >> BashOperator(
        task_id="validate_restore",
        env={"RESTORE_ID": "{{ ti.xcom_pull(task_ids='restore_isolated') }}",
             "CHECK_PG": "{{ params.restore_postgres | lower }}"},
        bash_command=validate_command, do_xcom_push=False, **recovery_task,
    )

with DAG(
    dag_id="validate_restore",
    description="Recheck an isolated restore without creating another copy",
    params={
        "restore_id": Param(type="string", pattern=restore_pattern, description="Full folder name under restores"),
        "check_database": Param(False, type="boolean", description="Compare restored PostgreSQL reporting rows with DuckDB Gold (DEV)"),
    },
    **recovery_options,
) as validate_dag:
    BashOperator(
        task_id="validate_restore",
        env={"RESTORE_ID": "{{ params.restore_id }}", "CHECK_PG": "{{ params.check_database | lower }}"},
        bash_command=validate_command, do_xcom_push=False, **recovery_task,
    )
