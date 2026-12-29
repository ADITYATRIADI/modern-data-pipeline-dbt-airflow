"""Rebuild historical days in isolation or restore the last published DuckDB tables."""
from ingestion.environment import DATABASE, DATA
import argparse
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from uuid import uuid4

from dotenv import dotenv_values
import duckdb
import psycopg2

from ingestion.build_marts import complete_dates
from ingestion.quality import RELATIONS, ROOT, validate

DOCKER = os.getenv("DBT_IN_DOCKER") == "1"
RECOVERY = DATA / "recovery"


def attach(db, path, mode):
    literal = path.resolve().as_posix().replace("'", "''")
    db.execute(f"ATTACH '{literal}' AS recovery_db ({mode})")


def copy_tables(db, source, destination):
    for schema in ("bronze", "silver", "gold"):
        db.execute(f"CREATE SCHEMA IF NOT EXISTS {destination}{schema}")
    for name in RELATIONS.values():
        db.execute(f"CREATE OR REPLACE TABLE {destination}{name} AS SELECT * FROM {source}{name}")


def check_day(db, day):
    validate(db)
    for name in RELATIONS.values():
        if db.execute(f"SELECT 1 FROM {name} WHERE ingestion_date IS DISTINCT FROM ? LIMIT 1", [day]).fetchone():
            raise ValueError(f"Unexpected snapshot date in {name}")


def archive(db, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=path.parent) as tmp:
        staged = Path(tmp) / "backup.duckdb"
        attach(db, staged, "READ_WRITE")
        try:
            copy_tables(db, "", "recovery_db.")
        finally:
            db.execute("DETACH recovery_db")
        staged.replace(path)


def restore(path, live, day):
    if not path.is_file() or not live.is_file():
        raise FileNotFoundError("Both the published backup and the existing warehouse are required")
    with duckdb.connect(str(live)) as db:
        attach(db, path, "READ_ONLY")
        db.execute("BEGIN")
        try:
            copy_tables(db, "recovery_db.", "")
            check_day(db, day)
            db.execute("COMMIT")
        except Exception:
            db.execute("ROLLBACK")
            raise


def restore_latest(env_file):
    env = {**dotenv_values(env_file), **os.environ}
    with closing(psycopg2.connect(
        host="host.docker.internal" if DOCKER else "localhost", dbname=DATABASE,
        user=env["DBT_MY_USER"], password=env["DBT_MY_PASSWORD"], connect_timeout=5
    )) as pg, pg, pg.cursor() as cur:
        cur.execute("SET LOCAL lock_timeout = '10s'")
        cur.execute("SELECT pg_advisory_xact_lock(602705)")
        cur.execute("SELECT publication_id, snapshot_date FROM reporting.publication_status")
        latest = cur.fetchone()
        if not latest:
            raise ValueError("No successful publication to restore")
        pub_id, day = latest
        path = RECOVERY / "published" / f"{pub_id}-{day}.duckdb"
        restore(path, DATA / "warehouse.duckdb", day)
        return day, path


def plan(start, end, root):
    if end < start:
        raise ValueError("End date precedes start date")
    days = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    available = complete_dates(root)
    missing = [str(day) for day in days if str(day) not in available]
    if missing:
        raise ValueError("Incomplete Parquet pairs: " + ", ".join(missing))
    return days


def rebuild(day, root, destination):
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=destination.parent) as tmp:
        work = Path(tmp)
        dbfile = work / "snapshot.duckdb"
        profile = {"my_dbt_project": {"target": "duckdb", "outputs": {"duckdb": {
            "type": "duckdb", "schema": "analytics", "path": dbfile.as_posix(), "threads": 4,
        }}}}
        (work / "profiles.yml").write_text(json.dumps(profile), encoding="utf-8")
        env = {**os.environ, "BRONZE_ROOT": str(root), "DBT_PROFILES_DIR": tmp,
               "DBT_LOG_PATH": str(work / "logs"), "RECOVERY_DBT_TARGET": str(work / "target")}
        subprocess.run([sys.executable, "-m", "ingestion.build_marts", "--date", str(day)],
                       cwd=ROOT, env=env, check=True)
        with duckdb.connect(str(dbfile), read_only=True) as db:
            check_day(db, day)
        dbfile.replace(destination)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--start", type=date.fromisoformat)
    mode.add_argument("--restore-latest", action="store_true")
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument("--env-file", type=Path, default=ROOT / ".env")
    args = parser.parse_args()
    if args.restore_latest and args.end:
        parser.error("--end requires --start")
    run = RECOVERY / "runs" / uuid4().hex
    run.mkdir(parents=True)
    print(f"Recovery log: {run / 'history.jsonl'}", flush=True)

    def log(status, **details):
        entry = dict(time=datetime.now(timezone.utc), status=status, **details)
        with (run / "history.jsonl").open("a", encoding="utf-8") as file:
            file.write(json.dumps(entry, default=str) + "\n")

    day = None
    try:
        if args.restore_latest:
            log("restoring")
            day, path = restore_latest(args.env_file)
            log("restored", day=day, backup=path.name)
            print(f"Restored DuckDB from {path.name}")
        else:
            root = Path(os.getenv("BRONZE_ROOT", DATA / "bronze")).resolve()
            log("planning", start=args.start, end=args.end or args.start)
            for day in plan(args.start, args.end or args.start, root):
                result = run / f"{day}.duckdb"
                log("building", day=day)
                rebuild(day, root, result)
                log("validated", day=day, file=result.name)
                print(f"Validated {result}", flush=True)
        log("completed")
    except Exception as exc:
        log("failed", day=day, error=type(exc).__name__)
        raise


if __name__ == "__main__":
    main()
