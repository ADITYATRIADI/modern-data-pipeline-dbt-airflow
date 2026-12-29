"""Run the same publication checks from dbt and the read-only local CLI."""
from ingestion.environment import DATA
import os
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
RELATIONS = {
    "bronze_sales_data": "bronze.sales_data",
    "bronze_transactions": "bronze.transactions",
    "stg_sales_data": "silver.stg_sales_data",
    "stg_transactions": "silver.stg_transactions",
    "fct_sales": "gold.fct_sales",
    "fct_transactions": "gold.fct_transactions",
    "mart_daily_sales": "gold.mart_daily_sales",
    "mart_daily_transactions": "gold.mart_daily_transactions",
}


def query(name):
    # Both singular tests have a single dbt config line and simple refs.
    config, sql = (ROOT / "tests" / f"{name}.sql").read_text(encoding="utf-8").split("\n", 1)
    if not config.startswith("{{ config("):
        raise ValueError(f"Unexpected config in {name}")
    for model, relation in RELATIONS.items():
        sql = sql.replace("{{ ref('" + model + "') }}", relation)
    if "{{" in sql or "{%" in sql:
        raise ValueError(f"Unresolved template in {name}")
    return sql


def validate(db):
    issues = db.execute(query("quality_facts")).fetchall()
    if db.execute(query("reconcile_bronze_gold")).fetchone():
        issues.append(("Reconciliation failed", "see tests/reconcile_bronze_gold.sql"))
    if issues:
        raise ValueError("Data quality failed: " + ", ".join(f"{k}={v}" for k, v in issues))


if __name__ == "__main__":
    folder = DATA
    with duckdb.connect(str(folder / "warehouse.duckdb"), read_only=True) as db:
        try:
            validate(db)
        except ValueError as error:
            raise SystemExit(str(error)) from None
    print("PASS: Silver to Gold fact checks and Bronze to Gold reconciliation.")
