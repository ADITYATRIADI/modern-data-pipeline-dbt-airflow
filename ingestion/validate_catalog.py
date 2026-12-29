"""Compare an existing generated catalog with live metadata without writing either."""
from contextlib import closing
import json
import os

import duckdb
import psycopg2

from ingestion.catalog import catalog, metadata
from ingestion.environment import DATABASE, DATA, NAME


def compare(path, entries):
    html = path.read_text(encoding="utf-8")
    start = '<script type="application/json" id="catalog">'
    published = json.loads(html.split(start, 1)[1].split("</script>", 1)[0])
    if not entries or published != entries:
        raise ValueError("Catalog missing or out of date")
    return len(entries), sum(len(entry["columns"]) for entry in entries)


def main():
    with closing(psycopg2.connect(
        host="localhost", port=5432, dbname=DATABASE, user=os.environ["DBT_MY_USER"],
        password=os.environ["DBT_MY_PASSWORD"], connect_timeout=5,
        options="-c default_transaction_read_only=on -c statement_timeout=10000"
    )) as pg, duckdb.connect(str(DATA / "warehouse.duckdb"), read_only=True) as db:
        with pg.cursor() as cur:
            cur.execute("SELECT current_database(), current_setting('transaction_read_only')")
            if cur.fetchone() != (DATABASE, "on"):
                raise ValueError("Unexpected database or access mode")
        entries = catalog(metadata(db, pg, os.environ["DBT_MY_SCHEMA"]))
        objects, columns = compare(DATA / "catalog/index.html", entries)
        print(f"{NAME}: catalog matches {objects} objects and {columns} columns.")


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        raise SystemExit(f"Catalog validation failed ({type(error).__name__}). "
                         "Check visibility, database locks and catalog freshness.") from None
