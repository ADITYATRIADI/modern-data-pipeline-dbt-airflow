"""Build a local searchable dictionary from database metadata and reviewed definitions."""
from ingestion.environment import DATABASE, DATA
import argparse
from contextlib import closing
from datetime import datetime, timezone, timedelta
import json
import os
from pathlib import Path
import re
import time
from tempfile import TemporaryDirectory

from dotenv import dotenv_values
import duckdb
import psycopg2
import yaml

ROOT = Path(__file__).resolve().parents[1]
FILES = ROOT / "ingestion"
DOCKER = os.getenv("DBT_IN_DOCKER") == "1"
REPORTS = {
    "bi_sales": ("Daily Power BI sales by date, category and region.", "reporting.fct_sales"),
    "bi_transactions": ("Daily Power BI transactions by date and status.", "reporting.mart_daily_transactions"),
    "bi_snapshots": ("Power BI snapshot age and row counts.", "reporting.publication_history, existing business views"),
    "bi_runs": ("Power BI workflow outcomes and durations.", "reporting.pipeline_events"),
    "bi_tasks": ("Power BI task outcomes and durations.", "reporting.pipeline_events"),
    "pipeline_events": ("One record per workflow or task in each run.", "Airflow"),
    "publication_history": ("One record per committed publication.", "publish_gold"),
    "publication_status": ("Most recently committed publication.", "reporting.publication_history"),
}


def metadata(db, pg, source_schema):
    fields = "c.table_schema, c.table_name, t.table_type, c.column_name, "
    tables = """ FROM information_schema.columns c JOIN information_schema.tables t
              USING (table_schema, table_name, table_catalog) """
    order = " ORDER BY c.table_schema, c.table_name, c.ordinal_position"
    rows = db.execute("SELECT " + fields + "c.data_type" + tables +
                      " WHERE c.table_schema IN ('bronze','silver','gold')" + order).fetchall()
    for row in rows:
        yield ("DuckDB", *row)
    with pg.cursor() as cur:
        cur.execute("SELECT " + fields + """
            CASE WHEN c.data_type='numeric' AND c.numeric_precision IS NOT NULL
              THEN 'numeric(' || c.numeric_precision || ',' || c.numeric_scale || ')'
              WHEN c.character_maximum_length IS NOT NULL
              THEN c.data_type || '(' || c.character_maximum_length || ')'
              ELSE c.data_type END""" + tables + """
            WHERE c.table_schema='reporting' OR
                  (c.table_schema=%s AND c.table_name IN ('sales_data','transactions'))
            """ + order, (source_schema,))
        for row in cur:
            yield ("PostgreSQL", *row)


def catalog(rows):
    glossary = yaml.safe_load((FILES / "dictionary.yml").read_text(encoding="utf-8"))
    models = yaml.safe_load((ROOT / "lakehouse/schema.yml").read_text(encoding="utf-8"))["models"]
    docs = {model["name"]: model for model in models}
    objects = {}
    for engine, schema, name, kind, column, dtype in rows:
        key = (engine, schema, name)
        if key not in objects:
            model = ("bronze_" if schema == "bronze" else "") + name
            meta = docs.get(model, {}) if engine == "DuckDB" else {}
            if engine == "DuckDB":
                sql = ROOT / "lakehouse" / schema / (model + ".sql")
                refs = re.findall(r"""ref\(\s*['"](\w+)['"]\s*\)""", sql.read_text()) if sql.exists() else []
                origin = name + ".parquet" if schema == "bronze" else ", ".join(refs)
                description = meta.get("description")
            elif schema != "reporting":
                description, origin = "Local source table for the Bronze export.", "PostgreSQL source"
            elif name in REPORTS:
                description, origin = REPORTS[name]
            elif name.startswith(("fct_", "mart_")) and name in docs:
                description, origin = docs[name].get("description"), "gold." + name
            else:
                description, origin = None, None
            objects[key] = dict(engine=engine, layer=schema, name=f"{schema}.{name}",
                                kind=kind, description=description or "Needs description",
                                origin=origin or "Needs mapping", columns=[])
            annotations = {c["name"].lower(): c for c in meta.get("columns", [])}
        normalized = column.lower().replace(" ", "_")
        annotation = annotations.get(column.lower(), {})
        meaning = glossary.get(normalized)
        if schema == "reporting" and normalized == "ingestion_date":
            meaning = "Snapshot when this reporting row was last inserted or changed."
        if name == "bi_sales" and normalized == "category":
            meaning = "Product category. Missing values appear as Unassigned."
        checks = [next(iter(v)) if isinstance(v, dict) else v for v in annotation.get("data_tests", [])]
        objects[key]["columns"].append([column, dtype, annotation.get("description") or meaning or "Needs description",
                                       ", ".join(checks)])
    return list(objects.values())


def generate(db, pg, source_schema, output):
    entries = catalog(metadata(db, pg, source_schema))
    payload = json.dumps(entries, ensure_ascii=True).replace("<", "\\u003c")
    stamp = datetime.now(timezone(timedelta(hours=7))).strftime("%d %b %Y %H:%M WIB")
    html = (FILES / "catalog.html").read_text(encoding="utf-8")
    rendered = html.replace("__CATALOG__", payload)
    if output.is_file():
        previous = output.read_text(encoding="utf-8")
        # Ignore the prior generation time, including across process restarts.
        previous = re.sub(r"<small>Generated [^<]*</small>",
                          "<small>Generated __STAMP__</small>", previous, count=1)
        if previous == rendered:
            return False
    html = rendered.replace("__STAMP__", stamp, 1)
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent) as tmp:
        path = Path(tmp) / "index.html"
        path.write_text(html, encoding="utf-8")
        path.replace(output)
    print(f"Catalog: {len(entries)} objects, {sum(len(t['columns']) for t in entries)} columns. {output}")
    return True


def refresh(env_file):
    env = {**dotenv_values(env_file), **os.environ}
    # Release both database handles between polls so dbt can write to DuckDB.
    with closing(psycopg2.connect(
        host="host.docker.internal" if DOCKER else "localhost", port=5432,
        dbname=DATABASE, user=env["DBT_MY_USER"], password=env["DBT_MY_PASSWORD"],
        connect_timeout=5, options="-c default_transaction_read_only=on -c statement_timeout=10000"
    )) as pg, duckdb.connect(str(DATA / "warehouse.duckdb"), read_only=True) as db:
        return generate(db, pg, env["DBT_MY_SCHEMA"], DATA / "catalog/index.html")


def watch(env_file):
    print("Watching database metadata and catalog definitions every 60 seconds.", flush=True)
    while True:
        try:
            if not refresh(env_file):
                print("Catalog unchanged.", flush=True)
        except Exception as exc:
            # Exception text can contain connection details or fragments of YAML.
            print(f"Catalog unavailable ({type(exc).__name__}). Keeping the previous file. "
                  "Check database access, DuckDB locks and YAML. Retrying in 60 seconds.", flush=True)
        time.sleep(60)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, default=ROOT / ".env")
    parser.add_argument("--watch", action="store_true", help="Poll metadata every 60 seconds")
    args = parser.parse_args()
    if args.watch:
        watch(args.env_file)
    elif not refresh(args.env_file):
        print("Catalog unchanged.")
