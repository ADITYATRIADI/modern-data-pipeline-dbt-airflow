"""Sync Airflow CLI metadata for the two report DAGs into PostgreSQL."""
from ingestion.environment import DATABASE
import argparse
from contextlib import closing
import json
import os
import subprocess

import psycopg2
from ingestion.serving import ensure_history

DAGS = ("daily_duckdb_reports", "backfill_duckdb_reports")


def airflow(*args):
    result = subprocess.run(["airflow", *args, "-o", "json"], check=True,
                            stdout=subprocess.PIPE, text=True, timeout=90)
    return json.loads(result.stdout)


def setup(cur):
    cur.execute("CREATE SCHEMA IF NOT EXISTS reporting")
    ensure_history(cur)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS reporting.pipeline_events (
            dag text NOT NULL, run text NOT NULL, task text NOT NULL,
            state text NOT NULL, started timestamptz, ended timestamptz,
            PRIMARY KEY (dag, run, task)
        )
    """)
    for view, condition in (("runs", "task = ''"), ("tasks", "task <> ''")):
        cur.execute(f"""
            CREATE OR REPLACE VIEW reporting.bi_{view} AS
            SELECT dag AS "DAG", run AS "Run ID", task AS "Task", state AS "State",
                (started AT TIME ZONE 'Asia/Jakarta')::date AS "Run date",
                started AT TIME ZONE 'Asia/Jakarta' AS "Started WIB",
                ended AT TIME ZONE 'Asia/Jakarta' AS "Ended WIB",
                round(extract(epoch FROM ended - started) * 1000)::bigint AS "Milliseconds"
            FROM reporting.pipeline_events WHERE {condition}
        """)
    cur.execute("SELECT to_regclass('reporting.bi_sales'), to_regclass('reporting.bi_transactions')")
    fallback = ""
    if all(cur.fetchone()):
        fallback = """
            UNION ALL
            SELECT 0, s.day, NULL::timestamp, s.volume, t.volume
            FROM (SELECT max("Snapshot") AS day, sum("Lines")::bigint AS volume FROM reporting.bi_sales) s
            JOIN (SELECT max("Snapshot") AS day, sum("Records")::bigint AS volume FROM reporting.bi_transactions) t
              ON s.day = t.day
            WHERE NOT EXISTS (SELECT 1 FROM reporting.publication_history)
        """
    cur.execute(f"""
        CREATE OR REPLACE VIEW reporting.bi_snapshots AS
        WITH history AS (
            SELECT publication_id, snapshot_date, published_at AT TIME ZONE 'Asia/Jakarta' AS published,
                   sales_rows, transaction_rows FROM reporting.publication_history
            {fallback}
        )
        SELECT publication_id AS "Publication ID", snapshot_date AS "Snapshot",
               published AS "Published WIB", sales_rows AS "Sales rows",
               transaction_rows AS "Transaction rows",
               (now() AT TIME ZONE 'Asia/Jakarta')::date - snapshot_date AS "Age days",
               CASE WHEN publication_id = 0 THEN 'Existing views' ELSE 'Publication log' END AS "Source"
        FROM history
    """)


def sync(pg, fetch=airflow):
    with pg, pg.cursor() as cur:
        cur.execute("SET LOCAL lock_timeout = '5s'")
        cur.execute("SELECT pg_advisory_xact_lock(602705)")
        setup(cur)
    for dag in DAGS:
        for run in fetch("dags", "list-runs", dag):
            key = (dag, run["run_id"])
            with pg, pg.cursor() as cur:
                cur.execute("""
                    SELECT 1 FROM reporting.pipeline_events
                    WHERE dag=%s AND run=%s AND task='' AND state=%s AND ended=%s
                """, (*key, run["state"], run["end_date"] or None))
                if cur.fetchone():
                    continue
            tasks = fetch("tasks", "states-for-dag-run", *key)
            with pg, pg.cursor() as cur:
                cur.execute("DELETE FROM reporting.pipeline_events WHERE dag=%s AND run=%s", key)
                for row in [run, *tasks]:
                    cur.execute("""
                        INSERT INTO reporting.pipeline_events (dag, run, task, state, started, ended)
                        VALUES (%s,%s,%s,%s,%s,%s)
                    """, (*key, row.get("task_id", ""), row["state"] or "pending",
                          row["start_date"] or None, row["end_date"] or None))
            print(f"Synced {dag}: {len(tasks)} tasks")


def record(pg, dag, run, task, state, started, ended, run_start):
    if dag not in DAGS or state not in ("success", "failed"):
        raise ValueError("Unexpected reporting event")
    final = task in ("publish_gold", "rebuild_snapshots") or state == "failed"
    with pg, pg.cursor() as cur:
        cur.execute("SET LOCAL lock_timeout = '5s'")
        cur.execute("SELECT to_regclass('reporting.bi_runs')")
        if cur.fetchone()[0] is None:
            cur.execute("SELECT pg_advisory_xact_lock(602705)")
            setup(cur)
        cur.execute("""
            INSERT INTO reporting.pipeline_events (dag, run, task, state, started, ended)
            VALUES (%s,%s,%s,%s,%s,%s)
            ON CONFLICT (dag, run, task) DO UPDATE SET
              state=excluded.state, started=excluded.started, ended=excluded.ended
            WHERE pipeline_events.ended IS NULL OR excluded.ended >= pipeline_events.ended
        """, (dag, run, task, state, started, ended))
        cur.execute("""
            INSERT INTO reporting.pipeline_events (dag, run, task, state, started, ended)
            VALUES (%s,%s,'',%s,%s,%s)
            ON CONFLICT (dag, run, task) DO UPDATE SET
              state=excluded.state, started=least(pipeline_events.started,excluded.started),
              ended=excluded.ended
            WHERE pipeline_events.ended IS NULL OR pipeline_events.ended < %s
        """, (dag, run, state if final else "running", run_start, ended if final else None, ended))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--event", nargs=7)
    args = parser.parse_args()
    with closing(psycopg2.connect(host="host.docker.internal", dbname=DATABASE,
                 user=os.environ["DBT_MY_USER"], password=os.environ["DBT_MY_PASSWORD"],
                 connect_timeout=5)) as pg:
        if args.event:
            record(pg, *args.event)
        else:
            sync(pg)
