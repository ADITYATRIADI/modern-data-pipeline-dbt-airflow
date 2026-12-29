"""Export the two local PostgreSQL sources as daily Bronze snapshots."""
from ingestion.environment import DATABASE, DATA
import argparse
import json
import os
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import psycopg2
from psycopg2 import sql
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[1]
SOURCES = ("sales_data", "transactions")
WIB = timezone(timedelta(hours=7))
# PostgreSQL type OIDs. Fail on schema changes instead of guessing from values.
TYPES = {23: pa.int32(), 700: pa.float32(), 1043: pa.string(), 25: pa.string()}


def source_layout(conn, schema, table):
    relation = sql.Identifier(schema, table)
    with conn.cursor() as cur:
        cur.execute(sql.SQL("SELECT count(*) FROM {}").format(relation))
        expected = cur.fetchone()[0]
        cur.execute(sql.SQL("SELECT * FROM {} LIMIT 0").format(relation))
        fields = []
        for col in cur.description:
            if col.type_code not in TYPES:
                raise ValueError(f"Unsupported type OID {col.type_code} for {table}.{col.name}")
            fields.append((col.name, TYPES[col.type_code]))
        if table == "transactions" and "transaction_id" in dict(fields):
            cur.execute(sql.SQL("""
                SELECT count(distinct nullif(trim(transaction_id), '')) FROM {}
            """).format(relation))
            if cur.fetchone()[0] != expected:
                raise ValueError("Blank or duplicate transaction_id")
    return expected, pa.schema(fields)


def export_table(conn, schema, table, path, state, full_refresh):
    expected, layout = source_layout(conn, schema, table)
    relation = sql.Identifier(schema, table)
    # Include names and values. A correction removes the old signature and adds a new one.
    digest = sql.SQL("sha256(convert_to(row_to_json(src)::text, 'UTF8'))")
    state.execute("DELETE FROM inventory")
    with conn.cursor(name="bronze_inventory") as cur:
        cur.execute(sql.SQL("SELECT {}, count(*) FROM {} src GROUP BY 1").format(digest, relation))
        while rows := cur.fetchmany(10000):
            state.executemany("INSERT INTO inventory VALUES (?, ?)", rows)

    previous = state.execute("SELECT layout FROM checkpoints WHERE source=?", (table,)).fetchone()
    reset = full_refresh or previous != (str(layout),)
    if reset:
        state.execute("DELETE FROM cache WHERE source=?", (table,))
    added, removed = state.execute("""
        SELECT coalesce(sum(max(delta,0)),0), coalesce(sum(max(-delta,0)),0)
        FROM (SELECT digest, sum(n) AS delta FROM (
            SELECT digest, n FROM inventory UNION ALL
            SELECT digest, -n FROM cache WHERE source=?
        ) GROUP BY digest)
    """, (table,)).fetchone()
    state.execute("DELETE FROM cache WHERE source=? AND digest NOT IN (SELECT digest FROM inventory)", (table,))
    state.execute("""UPDATE cache SET n=(SELECT n FROM inventory WHERE digest=cache.digest)
                     WHERE source=?""", (table,))
    missing = state.execute("""
        SELECT digest FROM inventory EXCEPT SELECT digest FROM cache WHERE source=?
    """, (table,)).fetchmany(10001)
    if len(missing) > 10000 and not reset:
        # Bound the size of the PostgreSQL array for very large changes.
        reset = True
    fetched = 0
    if missing:
        # One filtered scan. A cold start streams the entire table without an ID list.
        query = sql.SQL("SELECT {}, src.* FROM {} src").format(digest, relation)
        params = ()
        if not reset:
            query += sql.SQL(" WHERE {} = ANY(%s::bytea[])").format(digest)
            params = ([row[0] for row in missing],)
        with conn.cursor(name="bronze_changes") as cur:
            cur.execute(query, params)
            while rows := cur.fetchmany(10000):
                fetched += len(rows)
                state.executemany("""
                    INSERT OR IGNORE INTO cache(source, digest, payload, n)
                    SELECT ?, digest, ?, n FROM inventory WHERE digest=?
                """, ((table, json.dumps(row[1:]), row[0]) for row in rows))

    # Keep the full daily Parquet contract for existing consumers and historical builds.
    with pq.ParquetWriter(path, layout, compression="zstd") as writer:
        batch = []
        for payload, copies in state.execute("SELECT payload,n FROM cache WHERE source=?", (table,)):
            row = json.loads(payload)
            for _ in range(copies):
                batch.append(row)
                if len(batch) == 10000:
                    writer.write_table(pa.Table.from_arrays(list(zip(*batch)), schema=layout))
                    batch.clear()
        if batch:
            writer.write_table(pa.Table.from_arrays(list(zip(*batch)), schema=layout))

    with duckdb.connect(":memory:") as db:
        actual = db.execute(
            "SELECT count(*) FROM read_parquet(?, hive_partitioning=false)", [str(path)]
        ).fetchone()[0]
    if actual != expected or pq.read_schema(path) != layout:
        raise ValueError(f"Parquet validation failed for {table}: {expected=} {actual=}")
    return dict(rows=actual, fetched=fetched, added=added, removed=removed,
                mode="full" if reset else "incremental", layout=str(layout))


def snapshot(conn, schema, root, day, full_refresh=False):
    root.mkdir(parents=True, exist_ok=True)
    conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
    with closing(sqlite3.connect(root / "_ingestion.sqlite")) as state:
        state.executescript("""
            CREATE TABLE IF NOT EXISTS cache(source TEXT, digest BLOB, payload TEXT, n INTEGER,
                                             PRIMARY KEY(source, digest));
            CREATE TEMP TABLE inventory(digest BLOB PRIMARY KEY, n INTEGER);
            CREATE TABLE IF NOT EXISTS checkpoints(source TEXT PRIMARY KEY, day TEXT, layout TEXT, run_id INTEGER);
            CREATE TABLE IF NOT EXISTS audit(run_id INTEGER PRIMARY KEY, started TEXT, finished TEXT,
                                              day TEXT, status TEXT, details TEXT);
        """)
        def now():
            return datetime.now(WIB).isoformat()
        with state:
            run = state.execute("INSERT INTO audit(started,day,status) VALUES (?,?,'running')",
                                (now(), day.isoformat())).lastrowid
        stats = {}
        try:
            with TemporaryDirectory(dir=root) as tmp, state:
                state.execute("BEGIN IMMEDIATE")
                pending = []
                with conn:
                    for table in SOURCES:
                        staged = Path(tmp) / f"{table}.parquet"
                        summary = export_table(conn, schema, table, staged, state, full_refresh)
                        state.execute("INSERT OR REPLACE INTO checkpoints VALUES (?,?,?,?)",
                                      (table, day.isoformat(), summary.pop("layout"), run))
                        stats[table] = summary
                        dest = root / table / f"ingestion_date={day}" / staged.name
                        pending.append((staged, dest))
                for staged, dest in pending:
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    staged.replace(dest)
                state.execute("UPDATE audit SET finished=?,status='success',details=? WHERE run_id=?",
                              (now(), json.dumps(stats), run))
        except Exception as exc:
            with state:
                state.execute("UPDATE audit SET finished=?,status='failed',details=? WHERE run_id=?",
                              (now(), json.dumps({"error": type(exc).__name__}), run))
            raise
        print(f"Export {run}: {json.dumps(stats)}")
        return stats


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, default=ROOT / ".env")
    parser.add_argument("--full-refresh", action="store_true", help="Rebuild the row cache from PostgreSQL")
    parser.add_argument("--audit", action="store_true", help="Show ten recent exports without contacting PostgreSQL")
    args = parser.parse_args()
    root = Path(os.getenv("BRONZE_ROOT", DATA / "bronze"))
    if args.audit:
        database = (root / "_ingestion.sqlite").resolve()
        if not database.is_file():
            parser.error("No export history yet. Run ingestion.bronze first.")
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as state:
            state.row_factory = sqlite3.Row
            for row in state.execute("SELECT * FROM audit ORDER BY run_id DESC LIMIT 10"):
                entry = dict(row)
                entry["details"] = json.loads(entry["details"] or "{}")
                print(json.dumps(entry))
        return
    settings = {**dotenv_values(args.env_file), **os.environ}
    for key in ("DBT_MY_USER", "DBT_MY_PASSWORD", "DBT_MY_SCHEMA"):
        if settings.get(key) is None or (key != "DBT_MY_PASSWORD" and not settings[key]):
            parser.error(f"Missing {key} in environment or {args.env_file}")
    with closing(psycopg2.connect(
        host="host.docker.internal" if os.getenv("DBT_IN_DOCKER") == "1" else "localhost", port=5432, dbname=DATABASE, connect_timeout=10,
        user=settings["DBT_MY_USER"], password=settings["DBT_MY_PASSWORD"],
    )) as conn:
        day = datetime.now(WIB).date()
        snapshot(conn, settings["DBT_MY_SCHEMA"], root, day, args.full_refresh)
    # BashOperator passes the last stdout line to downstream tasks.
    print(day.isoformat())


if __name__ == "__main__":
    main()
