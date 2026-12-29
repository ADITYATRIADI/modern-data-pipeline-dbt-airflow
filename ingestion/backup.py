"""Verified local disaster recovery bundles. Never overwrite a running warehouse."""
import argparse
from contextlib import closing, nullcontext
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
from tempfile import TemporaryDirectory
from uuid import uuid4

import duckdb
import psycopg2
from psycopg2 import sql
import pyarrow.parquet as pq

from ingestion.environment import DATA, DATABASE, DOCKER, NAME

WIB = timezone(timedelta(hours=7))
ROOT = DATA / "backups"
PATTERN = re.compile(r"\d{4}-\d{2}-\d{2}_\d{6}_[a-f0-9]{12}")
SOURCES = ("sales_data", "transactions")


def client(name):
    binary = shutil.which(name)
    if not binary and os.name == "nt":
        home = Path(os.getenv("ProgramFiles", "C:/Program Files")) / "PostgreSQL"
        clients = [p for p in home.glob(f"*/bin/{name}.exe") if p.parents[1].name.isdigit()]
        if clients:
            binary = str(max(clients, key=lambda p: int(p.parents[1].name)))
    if not binary:
        raise RuntimeError(f"Install PostgreSQL client tools including {name}")
    return binary


def connection():
    return dict(host="host.docker.internal" if DOCKER else "localhost", port=5432,
                user=os.environ["DBT_MY_USER"], password=os.environ["DBT_MY_PASSWORD"],
                dbname=DATABASE, connect_timeout=10)


def run_pg(name, database, *args):
    config = connection()
    subprocess.run([client(name), "--no-password", "--host", config["host"], "--port", "5432",
                    "--username", config["user"], "--dbname", database, *args], check=True,
                   env={**os.environ, "PGPASSWORD": config["password"], "PGCONNECT_TIMEOUT": "10"})


def dump_postgres(path):
    source = os.environ["DBT_MY_SCHEMA"]
    with closing(psycopg2.connect(**connection())) as pg, pg.cursor() as cur:
        cur.execute("SELECT nspname FROM pg_namespace WHERE nspname IN (%s,'reporting')", (source,))
        schemas = sorted(row[0] for row in cur)
        if source not in schemas:
            raise ValueError("Configured source schema does not exist")
        patterns = ["--schema=" + '"' + s.replace('"', '""') + '"' for s in schemas]
        run_pg("pg_dump", DATABASE, "--format=custom", "--strict-names",
               "--file", str(path), *patterns)
    return schemas


def dump_files(folder):
    bronze = DATA / "bronze"
    cache = bronze / "_ingestion.sqlite"
    state = closing(sqlite3.connect(cache, timeout=10)) if cache.is_file() else nullcontext()
    with state as conn:
        if conn:
            conn.execute("BEGIN IMMEDIATE")
            if conn.execute("SELECT count(*) FROM (SELECT status FROM audit ORDER BY run_id DESC LIMIT 1) WHERE status='running'").fetchone()[0]:
                raise ValueError("Unfinished Bronze export. Inspect the export audit.")
        partitions = {name: {p.parent.name: p for p in (bronze / name).glob(f"ingestion_date=*/{name}.parquet")}
                      for name in SOURCES}
        if partitions[SOURCES[0]].keys() != partitions[SOURCES[1]].keys():
            raise ValueError("Incomplete Parquet pairs")
        for files in partitions.values():
            for source in files.values():
                dest = folder / "bronze" / source.relative_to(bronze)
                dest.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(source, dest)
        if conn:
            dest = folder / "bronze/_ingestion.sqlite"
            dest.parent.mkdir(exist_ok=True)
            with closing(sqlite3.connect(cache)) as reader, closing(sqlite3.connect(dest)) as target:
                reader.backup(target)
    with duckdb.connect(str(DATA / "warehouse.duckdb"), read_only=True) as db:
        target = (folder / "warehouse.duckdb").resolve().as_posix().replace("'", "''")
        db.execute(f"ATTACH '{target}' AS backup_copy (READ_WRITE)")
        db.execute("COPY FROM DATABASE warehouse TO backup_copy")
        db.execute("DETACH backup_copy")
    return len(partitions[SOURCES[0]])


def inventory(folder):
    files = {}
    for path in sorted(folder.rglob("*")):
        if path.is_symlink():
            raise ValueError("Unexpected link in backup")
        if path.is_file() and path != folder / "manifest.json":
            with path.open("rb") as stream:
                files[path.relative_to(folder).as_posix()] = hashlib.file_digest(stream, "sha256").hexdigest()
    return files


def verify(folder, original=None):
    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    if (manifest.get("format") != "warehouse-v1" or manifest["id"] != (original or folder.name) or manifest["environment"] != NAME
            or manifest["database"] != DATABASE or manifest["files"] != inventory(folder)):
        raise ValueError("Incorrect environment or backup integrity failure")
    subprocess.run([client("pg_restore"), "--file", os.devnull, str(folder / "postgres.dump")], check=True)
    with duckdb.connect(str(folder / "warehouse.duckdb"), read_only=True) as db:
        db.execute("SHOW DATABASES").fetchall()
    for path in (folder / "bronze").rglob("*.parquet"):
        pq.read_metadata(path)
    cache = folder / "bronze/_ingestion.sqlite"
    if cache.exists():
        with closing(sqlite3.connect(cache.as_uri() + "?mode=ro", uri=True)) as db:
            if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                raise ValueError("Invalid Bronze checkpoint")
    return manifest


def bundles(root):
    return sorted(p for p in root.iterdir() if PATTERN.fullmatch(p.name)
                  and p.is_dir() and not p.is_symlink() and (p / "manifest.json").is_file())


def select(root, requested):
    choices = [p for p in bundles(root) if p.name == requested or p.name[:10] == requested]
    if not choices:
        raise ValueError("No completed backup for this date or ID")
    return max(choices, key=lambda p: (p.name[:17], p.stat().st_mtime_ns))


def prune(root, keep, days, today):
    if not days:
        return
    for path in bundles(root):
        if path == keep or date.fromisoformat(path.name[:10]) > today - timedelta(days=days):
            continue
        if path.resolve().parent != root.resolve():
            raise ValueError("Invalid backup directory")
        try:
            meta = verify(path)
        except (ValueError, KeyError, OSError, subprocess.CalledProcessError, duckdb.Error, sqlite3.Error):
            print(f"Skipping unverified directory {path.name}")
            continue
        if meta["id"] == path.name:
            shutil.rmtree(path)
            print(f"Expired {path.name}")


def create(days):
    ROOT.mkdir(parents=True, exist_ok=True)
    now = datetime.now(WIB)
    key = now.strftime("%Y-%m-%d_%H%M%S_") + uuid4().hex[:12]
    final = ROOT / key
    with TemporaryDirectory(dir=ROOT) as tmp:
        staged = Path(tmp) / key
        staged.mkdir()
        schemas = dump_postgres(staged / "postgres.dump")
        pairs = dump_files(staged)
        info = dict(format="warehouse-v1", id=key, environment=NAME, database=DATABASE,
                    started=now.isoformat(), schemas=schemas, parquet_days=pairs, files=inventory(staged))
        (staged / "manifest.json").write_text(json.dumps(info, indent=2), encoding="utf-8")
        verify(staged)
        staged.rename(final)
    print(f"Verified {final} ({pairs} Parquet days)")
    prune(ROOT, final, days, now.date())


def restore(source, postgres):
    if postgres and NAME != "dev":
        raise ValueError("Database creation is only available in DEV")
    verify(source)
    folder = DATA / "restores"
    folder.mkdir(parents=True, exist_ok=True)
    suffix = uuid4().hex[:12]
    dest = folder / (source.name + "_" + suffix)
    with TemporaryDirectory(dir=folder) as tmp:
        copy = shutil.copytree(source, Path(tmp) / source.name)
        verify(copy)
        copy.rename(dest)
    print(f"Restored files to {dest}")
    if postgres:
        target = f"restore_{NAME}_{suffix}"
        with closing(psycopg2.connect(**connection())) as pg:
            pg.autocommit = True
            with pg.cursor() as cur:
                cur.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0").format(sql.Identifier(target)))
                cur.execute(sql.SQL("REVOKE ALL ON DATABASE {} FROM PUBLIC").format(sql.Identifier(target)))
        print(f"New recovery database: {target}")
        run_pg("pg_restore", target, "--single-transaction", "--no-owner", "--no-privileges",
               str(dest / "postgres.dump"))
    # BashOperator returns the final output line as the restore ID.
    print(dest.name)


def check_restored_reports(db, parquet_days):
    """Use only materialized tables inside the isolated warehouse."""
    from ingestion.quality import RELATIONS, validate

    expected = set(RELATIONS.values())
    relations = dict(db.execute("""
        SELECT table_schema || '.' || table_name, table_type
        FROM information_schema.tables
        WHERE table_catalog = current_database()
          AND table_schema IN ('bronze', 'silver', 'gold')
    """).fetchall())
    if not relations and not parquet_days:
        print("SKIPPED: no reporting tables or Parquet days. Business data was not validated.")
        return False
    missing = sorted(name for name in expected if relations.get(name) != "BASE TABLE")
    if missing:
        raise ValueError("Missing materialized restore tables: " + ", ".join(missing))
    validate(db)
    for name in ("gold.fct_sales", "gold.fct_transactions"):
        count, first, last = db.execute(
            f"SELECT count(*), min(ingestion_date), max(ingestion_date) FROM {name}"
        ).fetchone()
        print(f"{name}: {count} rows, ingestion dates {first} to {last}")
    print("PASS: restored Silver to Gold facts and Bronze to Gold daily totals")
    return True


def export_counts(root):
    """Use the last successful export per day, including reruns and backfills."""
    cache = root / "_ingestion.sqlite"
    if not cache.is_file():
        return {}
    with closing(sqlite3.connect(cache.as_uri() + "?mode=ro", uri=True)) as db:
        columns = {row[1] for row in db.execute("PRAGMA table_info(audit)")}
        if not {"day", "details", "status", "run_id"} <= columns:
            return {}
        return dict(db.execute("""
            SELECT day, details FROM audit WHERE status='success' ORDER BY run_id
        """))


def check_parquet_history(folder, expected_days):
    root = folder / "bronze"
    audit = export_counts(root)
    days = set()
    for path in root.rglob("*.parquet"):
        parts = path.relative_to(root).parts
        if len(parts) != 3 or parts[0] not in SOURCES or parts[2] != parts[0] + ".parquet":
            raise ValueError("Unexpected restored Parquet path")
        day = parts[1].removeprefix("ingestion_date=")
        if parts[1] != f"ingestion_date={date.fromisoformat(day)}":
            raise ValueError("Invalid restored Parquet partition")
        days.add(day)
    if len(days) != expected_days:
        raise ValueError("Parquet day count differs from manifest")

    audited = 0
    for day in sorted(days):
        stats = json.loads(audit[day]) if day in audit else None
        for name in SOURCES:
            path = root / name / f"ingestion_date={day}" / f"{name}.parquet"
            if not path.is_file():
                raise ValueError(f"Missing restored Parquet for {name} on {day}")
            with pq.ParquetFile(path) as parquet:
                count = sum(batch.num_rows for batch in parquet.iter_batches(batch_size=16384))
                if count != parquet.metadata.num_rows:
                    raise ValueError(f"Parquet metadata count mismatch for {name} on {day}")
            if day in audit and count != stats[name]["rows"]:
                raise ValueError(f"Export audit count mismatch for {name} on {day}: "
                                 f"expected {stats[name]['rows']}, read {count}")
        if day in audit:
            audited += 1
        else:
            print(f"SKIPPED: no successful export audit for {day}. Both files were read.")
    print(f"Parquet history: {len(days)} complete days read, {audited} matched export counts")
    return audited


def check_restored_parquet(db, folder):
    """Match the materialized Bronze snapshot to its isolated raw inputs."""
    snapshot = None
    for name in SOURCES:
        table = f"bronze.{name}"
        days = db.execute(f"SELECT DISTINCT ingestion_date FROM {table} LIMIT 2").fetchall()
        if len(days) != 1 or type(days[0][0]) is not date:
            raise ValueError(f"Expected one Bronze ingestion date in {table}")
        day = days[0][0]
        if snapshot is not None and snapshot != day:
            raise ValueError("Restored Bronze ingestion dates differ")
        snapshot = day
        path = folder / "bronze" / name / f"ingestion_date={day}" / f"{name}.parquet"
        if not path.is_file():
            raise ValueError(f"Missing restored Parquet for {table} on {day}")
        source = "read_parquet(?, hive_partitioning=true)"
        raw = db.execute(f"SELECT * FROM {source} LIMIT 0", [str(path)]).description
        columns = db.execute(f"SELECT * FROM {table} LIMIT 0").description
        if [c[:2] for c in raw] != [c[:2] for c in columns]:
            raise ValueError(f"Restored Parquet schema mismatch for {table} on {day}")
        # Compare in both directions and preserve duplicate occurrences.
        missing, extra = db.execute(f"""
            WITH raw AS (SELECT * FROM {source}),
            missing AS (SELECT * FROM raw EXCEPT ALL SELECT * FROM {table}),
            extra AS (SELECT * FROM {table} EXCEPT ALL SELECT * FROM raw)
            SELECT (SELECT count(*) FROM missing), (SELECT count(*) FROM extra)
        """, [str(path)]).fetchone()
        if missing or extra:
            raise ValueError(f"Restored Parquet mismatch for {table} on {day}: "
                             f"{missing} missing and {extra} extra Bronze rows")
        print(f"PASS: restored Parquet matches {table} on {day}")


def check_restored_postgres(db, target, schemas, has_reports):
    """Compare the two isolated copies using a consistent read-only snapshot."""
    from itertools import zip_longest
    from ingestion.serving import TABLES

    with closing(psycopg2.connect(**dict(connection(), dbname=target))) as pg:
        pg.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with pg.cursor() as cur:
            cur.execute("SELECT nspname FROM pg_namespace WHERE nspname = ANY(%s)", (schemas,))
            if sorted(r[0] for r in cur) != sorted(schemas):
                raise ValueError("Missing restored PostgreSQL schema")
            cur.execute("SELECT table_name FROM information_schema.tables "
                        "WHERE table_schema='reporting' AND table_type='BASE TABLE'")
            available = {r[0] for r in cur}
        if not has_reports and not available.intersection(TABLES):
            print("SKIPPED: neither copy contains published reports")
            return
        if not has_reports or not set(TABLES).issubset(available):
            raise ValueError("Incomplete restored reporting tables across PostgreSQL and DuckDB")

        for name in TABLES:
            # Sort on every column so duplicate rows are compared individually.
            result = db.execute(f"SELECT * FROM gold.{name} ORDER BY ALL ASC NULLS LAST")
            fields = [sql.Identifier(col[0]) for col in result.description]
            order = [sql.SQL('{} COLLATE "C" NULLS LAST').format(field)
                     if str(col[1]) == "VARCHAR" else sql.SQL("{} NULLS LAST").format(field)
                     for field, col in zip(fields, result.description)]
            with pg.cursor() as cur:
                cur.execute(sql.SQL("SELECT * FROM reporting.{} LIMIT 0").format(sql.Identifier(name)))
                if {c.name for c in cur.description} != {c[0] for c in result.description}:
                    raise ValueError(f"Restored column mismatch: reporting.{name}")
            statement = sql.SQL("SELECT {} FROM reporting.{} ORDER BY {}").format(
                sql.SQL(", ").join(fields), sql.Identifier(name), sql.SQL(", ").join(order))
            with pg.cursor(name="compare_restore") as rows:
                rows.execute(statement)
                count = 0
                for expected, actual in zip_longest(iter(result.fetchone, None), rows):
                    if expected != actual:
                        raise ValueError(f"Restored row mismatch: reporting.{name} at sorted row {count + 1}")
                    count += 1
                print(f"PASS: reporting.{name} matches gold.{name} ({count} rows)")


HISTORY = DATA / "restore_history.sqlite"


def record_validation(report):
    with closing(sqlite3.connect(HISTORY, timeout=15)) as db, db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS validations (
                id INTEGER PRIMARY KEY, environment TEXT NOT NULL, restore_id TEXT NOT NULL,
                started_wib TEXT NOT NULL, finished_wib TEXT NOT NULL,
                result TEXT NOT NULL, failed_stage TEXT, error_type TEXT,
                parquet_days INTEGER, audited_days INTEGER, postgres_check TEXT NOT NULL
            )
        """)
        db.execute("""
            INSERT INTO validations (environment, restore_id, started_wib, finished_wib,
                result, failed_stage, error_type, parquet_days, audited_days, postgres_check)
            VALUES (:environment, :restore_id, :started, :finished, :result, :failed_stage,
                    :error_type, :parquet_days, :audited_days, :postgres_check)
        """, report)


def show_history():
    if not HISTORY.exists():
        print("No restore validations recorded yet.")
        return
    with closing(sqlite3.connect(HISTORY.as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        for row in db.execute("""
            SELECT * FROM validations WHERE environment=? ORDER BY id DESC LIMIT 20
        """, (NAME,)):
            print(json.dumps(dict(row)))


def validate_restore(key, postgres=False):
    if not re.fullmatch(PATTERN.pattern + r"_[a-f0-9]{12}", key):
        raise ValueError("Expected the complete restore folder name")
    folder = DATA / "restores" / key
    if folder.is_symlink() or not folder.is_dir():
        raise ValueError("Invalid restore folder")
    original, suffix = key.rsplit("_", 1)
    report = dict(environment=NAME, restore_id=key, started=datetime.now(WIB).isoformat(),
                  parquet_days=None, audited_days=None, failed_stage=None, error_type=None,
                  postgres_check="not_run" if postgres else "not_requested")
    stage = "integrity"
    try:
        info = verify(folder, original)
        stage = "parquet_history"
        report["parquet_days"] = info["parquet_days"]
        report["audited_days"] = check_parquet_history(folder, info["parquet_days"])
        stage = "duckdb_reports"
        with duckdb.connect(str(folder / "warehouse.duckdb"), read_only=True) as db:
            tables = db.execute("SELECT count(*) FROM information_schema.tables").fetchone()[0]
            print(f"DuckDB relations: {tables}, Parquet days: {info['parquet_days']}")
            has_reports = check_restored_reports(db, info["parquet_days"])
            if has_reports:
                stage = "parquet_bronze"
                check_restored_parquet(db, folder)
            if postgres:
                stage = "postgres"
                check_restored_postgres(db, f"restore_{NAME}_{suffix}", info["schemas"], has_reports)
                report["postgres_check"] = "passed" if has_reports else "skipped"
        complete = has_reports and report["audited_days"] == report["parquet_days"]
        report["result"] = "PASS" if complete else "PARTIAL"
    except Exception as error:
        report.update(result="FAILED", failed_stage=stage, error_type=type(error).__name__)
        if stage == "postgres":
            report["postgres_check"] = "failed"
        raise
    finally:
        if "result" in report:
            report["finished"] = datetime.now(WIB).isoformat()
            record_validation(report)
    print(f"Verified isolated restore {key} ({report['result']})")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--create", action="store_true")
    action.add_argument("--history", action="store_true", help="Show the last 20 restore validations")
    action.add_argument("--list", action="store_true")
    action.add_argument("--verify", metavar="DATE_OR_ID")
    action.add_argument("--restore", metavar="DATE_OR_ID")
    action.add_argument("--validate-restore", metavar="RESTORE_ID")
    parser.add_argument("--check-database", action="store_true")
    parser.add_argument("--new-database", action="store_true")
    parser.add_argument("--retention-days", type=int, choices=[0, 7, 14, 30], default=0)
    args = parser.parse_args()
    if args.new_database and not args.restore:
        parser.error("--new-database requires --restore")
    if args.check_database and not args.validate_restore:
        parser.error("--check-database requires --validate-restore")
    if args.validate_restore:
        validate_restore(args.validate_restore, args.check_database)
    elif args.create:
        create(args.retention_days)
    elif args.history:
        show_history()
    elif args.list:
        for path in bundles(ROOT) if ROOT.exists() else []:
            print(path.name)
    elif args.verify:
        print("Verified", verify(select(ROOT, args.verify))["id"])
    else:
        restore(select(ROOT, args.restore), args.new_database)


if __name__ == "__main__":
    main()
