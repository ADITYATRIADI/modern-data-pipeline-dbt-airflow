"""Publish one reconciled DuckDB snapshot to PostgreSQL in a single transaction."""
from ingestion.environment import DATABASE, DATA
import argparse
from contextlib import closing
from datetime import date
import os
from pathlib import Path

import duckdb
from dotenv import dotenv_values
import psycopg2
from psycopg2.extras import execute_values

from ingestion.recovery import RECOVERY, archive, check_day

ROOT = Path(__file__).resolve().parents[1]
TABLES = ("fct_sales", "fct_transactions", "mart_daily_sales", "mart_daily_transactions")


def ensure_history(cur):
    cur.execute("""
        CREATE TABLE IF NOT EXISTS reporting.publication_history (
            publication_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            snapshot_date date NOT NULL,
            published_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            sales_rows bigint NOT NULL,
            transaction_rows bigint NOT NULL,
            sales_groups bigint NOT NULL,
            transaction_groups bigint NOT NULL
        )
    """)


def record_publication(cur, day, counts):
    ensure_history(cur)
    cur.execute("""
        INSERT INTO reporting.publication_history
            (snapshot_date, sales_rows, transaction_rows, sales_groups, transaction_groups)
        VALUES (%s, %s, %s, %s, %s) RETURNING publication_id
    """, (day, counts["fct_sales"], counts["fct_transactions"],
          counts["mart_daily_sales"], counts["mart_daily_transactions"]))
    publication_id = cur.fetchone()[0]
    cur.execute("""
        CREATE OR REPLACE VIEW reporting.publication_status AS
        SELECT publication_id, snapshot_date,
               published_at AT TIME ZONE 'Asia/Jakarta' AS published_wib,
               (now() AT TIME ZONE 'Asia/Jakarta')::date - snapshot_date AS age_days,
               sales_rows, transaction_rows, sales_groups, transaction_groups
        FROM reporting.publication_history
        ORDER BY publication_id DESC LIMIT 1
    """)
    return publication_id


def show_status(pg):
    with pg.cursor() as cur:
        cur.execute("SELECT to_regclass('reporting.publication_status')")
        if cur.fetchone()[0] is None:
            raise SystemExit("No publication history yet. Run publish_gold first.")
        cur.execute("SELECT * FROM reporting.publication_status")
        row = cur.fetchone()
        if row is None:
            raise SystemExit("No publication recorded.")
        for column, value in zip(cur.description, row):
            print(f"{column.name} = {value}")


KEYS = {
    "fct_transactions": ("transaction_id",),
    "mart_daily_sales": ("sale_date",),
    "mart_daily_transactions": ("transaction_date", "status"),
}


def sync_table(cur, name, fields, columns, full_refresh):
    """Synchronize a staged snapshot. Only business values participate in comparison."""
    target = f"reporting.{name}"
    stage = f"stage_{name}"
    payload = ", ".join(f'"{col}"' for col in fields if col != "ingestion_date")
    if full_refresh:
        cur.execute(f"DELETE FROM {target}")
        removed = cur.rowcount
        cur.execute(f"INSERT INTO {target} ({columns}) SELECT {columns} FROM {stage}")
    elif name in KEYS:
        keys = KEYS[name]
        key_list = ", ".join(keys)
        match = " AND ".join(f"s.{key} = t.{key}" for key in keys)
        cur.execute(f"CREATE UNIQUE INDEX IF NOT EXISTS {name}_sync_key ON {target} ({key_list})")
        cur.execute(f"DELETE FROM {target} t WHERE NOT EXISTS (SELECT FROM {stage} s WHERE {match})")
        removed = cur.rowcount
        assignments = ", ".join(f'"{col}" = excluded."{col}"' for col in fields if col not in keys)
        updated = ", ".join(f'excluded."{col}"' for col in fields if col != "ingestion_date")
        current = ", ".join(f't."{col}"' for col in fields if col != "ingestion_date")
        cur.execute(f"""
            INSERT INTO {target} AS t ({columns}) SELECT {columns} FROM {stage}
            ON CONFLICT ({key_list}) DO UPDATE SET {assignments}
            WHERE ROW({current}) IS DISTINCT FROM ROW({updated})
        """)
    else:
        # CTIDs identify copies only within this DELETE statement. No synthetic sales ID.
        cur.execute(f"""
            DELETE FROM {target} WHERE ctid IN (
                SELECT rid FROM (
                    SELECT rid,
                        row_number() OVER (PARTITION BY {payload} ORDER BY rid NULLS LAST) AS occurrence,
                        count(*) FILTER (WHERE rid IS NULL) OVER (PARTITION BY {payload}) AS wanted
                    FROM (
                        SELECT ctid AS rid, {payload} FROM {target}
                        UNION ALL SELECT NULL, {payload} FROM {stage}
                    ) copies
                ) ranked WHERE rid IS NOT NULL AND occurrence > wanted
            )
        """)
        removed = cur.rowcount
        cur.execute(f"""
            INSERT INTO {target} ({payload}, ingestion_date)
            SELECT missing.*, (SELECT ingestion_date FROM {stage} LIMIT 1) FROM (
                SELECT {payload} FROM {stage} EXCEPT ALL SELECT {payload} FROM {target}
            ) missing
        """)
    written = cur.rowcount
    cur.execute(f"""
        SELECT EXISTS (
            (SELECT {payload} FROM {stage} EXCEPT ALL SELECT {payload} FROM {target})
            UNION ALL
            (SELECT {payload} FROM {target} EXCEPT ALL SELECT {payload} FROM {stage})
        )
    """)
    if cur.fetchone()[0]:
        raise ValueError(f"Payload mismatch in {name}")
    print(f"{name}: deleted={removed}, inserted_or_updated={written}")


def publish(db, pg, day, full_refresh=False):
    with pg, pg.cursor() as cur:
        cur.execute("SET LOCAL lock_timeout = '10s'")
        cur.execute("SELECT pg_advisory_xact_lock(602705)")
        cur.execute("CREATE SCHEMA IF NOT EXISTS reporting")
        if not full_refresh:
            cur.execute("SELECT to_regclass('reporting.publication_history')")
            last = None
            if cur.fetchone()[0] is not None:
                cur.execute("SELECT snapshot_date FROM reporting.publication_history ORDER BY publication_id DESC LIMIT 1")
                last = cur.fetchone()
            if not last:
                # Existing installations may predate publication history.
                cur.execute("SELECT to_regclass('reporting.fct_sales'), to_regclass('reporting.fct_transactions')")
                if all(cur.fetchone()):
                    cur.execute("""
                        SELECT greatest((SELECT max(ingestion_date) FROM reporting.fct_sales),
                                        (SELECT max(ingestion_date) FROM reporting.fct_transactions))
                    """)
                    last = cur.fetchone()
            if last and last[0] and day < last[0]:
                raise ValueError(f"Snapshot older than {last[0]}. Use --full-refresh for an intentional restore.")
        counts = {}
        for name in TABLES:
            count, wrong = db.execute(f"""
                SELECT count(*), count(*) FILTER (WHERE ingestion_date IS DISTINCT FROM ?)
                FROM gold.{name}
            """, [day]).fetchone()
            if wrong:
                raise ValueError(f"Unexpected snapshot in {name}")
            rows = db.execute(f"SELECT * FROM gold.{name}")
            fields = []
            for col, dtype, *_ in rows.description:
                if not col.isidentifier():
                    raise ValueError("Unexpected Gold column")
                kind = "numeric(38,0)" if str(dtype) == "HUGEINT" else str(dtype)
                fields.append(f'"{col}" {kind}')
            cur.execute(f"CREATE TABLE IF NOT EXISTS reporting.{name} ({', '.join(fields)})")
            cur.execute(f"CREATE TEMP TABLE stage_{name} (LIKE reporting.{name}) ON COMMIT DROP")
            names = [col[0] for col in rows.description]
            columns = ", ".join(f'"{c[0]}"' for c in rows.description)
            while batch := rows.fetchmany(2000):
                execute_values(cur, f"INSERT INTO stage_{name} ({columns}) VALUES %s", batch)
            sync_table(cur, name, names, columns, full_refresh)
            cur.execute(f"SELECT count(*) FROM reporting.{name}")
            if cur.fetchone()[0] != count:
                raise ValueError(f"Row count mismatch in {name}")
            counts[name] = count
            print(f"Staged {name}: {count} rows")
        cur.execute("""
            CREATE OR REPLACE VIEW reporting.bi_sales AS
            SELECT sale_date AS "Sale date", coalesce(region,'Unassigned') AS "Region",
                coalesce(product_category,'Unassigned') AS "Category", count(*) AS "Lines",
                sum(quantity_sold)::bigint AS "Units",
                (sum(sales_amount)*100)::bigint AS "Sales cents", %s::date AS "Snapshot"
            FROM reporting.fct_sales GROUP BY 1,2,3
        """, (day,))
        cur.execute("""
            CREATE OR REPLACE VIEW reporting.bi_transactions AS
            SELECT transaction_date AS "Transaction date", status AS "Status",
                transaction_count AS "Records", (reported_amount*100)::bigint AS "Reported cents",
                (successful_amount*100)::bigint AS "Successful cents", %s::date AS "Snapshot"
            FROM reporting.mart_daily_transactions
        """, (day,))
        cur.execute("""
            SELECT (SELECT sum("Sales cents") FROM reporting.bi_sales)
                IS DISTINCT FROM (SELECT sum(total_sales_amount)*100 FROM reporting.mart_daily_sales)
        """)
        if cur.fetchone()[0]:
            raise ValueError("Sales total mismatch")
        publication_id = record_publication(cur, day, counts)
        archive(db, RECOVERY / "published" / f"{publication_id}-{day}.duckdb")
    print(f"Published reporting snapshot {day}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--date", type=date.fromisoformat)
    action.add_argument("--status", action="store_true", help="Read the latest PostgreSQL publication")
    parser.add_argument("--env-file", type=Path, default=ROOT / ".env")
    parser.add_argument("--full-refresh", action="store_true", help="Replace reporting rows, allowing older snapshots")
    args = parser.parse_args()
    if args.full_refresh and args.status:
        parser.error("--full-refresh requires --date")
    env = {**dotenv_values(args.env_file), **os.environ}
    docker = os.getenv("DBT_IN_DOCKER") == "1"
    connection = dict(host="host.docker.internal" if docker else "localhost",
                      dbname=DATABASE, port=5432, user=env["DBT_MY_USER"],
                      password=env["DBT_MY_PASSWORD"], connect_timeout=10)
    if args.status:
        with closing(psycopg2.connect(**connection)) as pg:
            show_status(pg)
        return
    folder = DATA
    with duckdb.connect(str(folder / "warehouse.duckdb"), read_only=True) as db:
        check_day(db, args.date)
        with closing(psycopg2.connect(**connection)) as pg:
            publish(db, pg, args.date, args.full_refresh)
            # Publishing has committed. A documentation failure must not trigger a second publication.
            try:
                from ingestion.catalog import generate
                generate(db, pg, env.get("DBT_MY_SCHEMA"), folder / "catalog/index.html")
            except Exception as error:
                print(f"Catalog refresh failed ({type(error).__name__}). Rerun python -m ingestion.catalog.")


if __name__ == "__main__":
    main()
