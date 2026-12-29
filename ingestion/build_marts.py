"""Choose a complete pair of daily snapshots and build the DuckDB lakehouse."""
from ingestion.environment import DATA, LOCAL
import argparse
import json
import os
from datetime import date
from pathlib import Path
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]


def complete_dates(root):
    days = []
    for source in ("sales_data", "transactions"):
        found = set()
        for path in (root / source).glob(f"ingestion_date=*/{source}.parquet"):
            value = path.parent.name.split("=", 1)[1]
            try:
                if date.fromisoformat(value).isoformat() == value:
                    found.add(value)
            except ValueError:
                continue
        days.append(found)
    return days[0] & days[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", help="YYYY-MM-DD (defaults to latest complete pair)")
    parser.add_argument("--stage", choices=["bronze", "silver", "gold", "reconcile"])
    parser.add_argument("--full-refresh", action="store_true", help="Rebuild incremental Gold tables")
    args = parser.parse_args()
    if args.full_refresh and args.stage not in (None, "gold"):
        parser.error("--full-refresh applies to a full build or the gold stage")
    root = Path(os.environ.get("BRONZE_ROOT", DATA / "bronze")).resolve()
    days = complete_dates(root)
    day = args.date or max(days, default=None)
    if day not in days:
        parser.error(f"No complete snapshot for {day or 'any date'} in {root}. Run ingestion.bronze first.")
    dbt = shutil.which("dbt", path=str(Path(sys.executable).parent)) or shutil.which("dbt")
    if not dbt:
        parser.error("Install requirements-duckdb.txt first")
    print(f"Building snapshot {day}", flush=True)
    command = "build"
    selection = ["--select", "tag:lakehouse"]
    if args.stage == "reconcile":
        command = "test"
        selection = ["--select", "reconcile_bronze_gold", "quality_facts"]
    elif args.stage:
        selection = ["--select", f"path:lakehouse/{args.stage}", "--exclude", "reconcile_bronze_gold", "quality_facts"]
    if args.full_refresh:
        selection.append("--full-refresh")
    target = Path(os.getenv("RECOVERY_DBT_TARGET", LOCAL / "target/lakehouse"))
    result = subprocess.call([
        dbt, command, "--target", "duckdb", "--profiles-dir", os.getenv("DBT_PROFILES_DIR", "."),
        "--target-path", str(target), *selection,
        "--vars", json.dumps({"snapshot_date": day}),
    ], cwd=ROOT, env={**os.environ, "BRONZE_ROOT": root.as_posix()})

    if result:
        return result
    # dbt can return zero for a selector that matched nothing.
    results = json.loads((ROOT / target / "run_results.json").read_text())["results"]
    if not results or any(row["status"] not in ("success", "pass") for row in results):
        raise RuntimeError(f"Incomplete dbt results for {args.stage or 'full build'}")
    if args.stage in (None, "reconcile"):
        for test in ("quality_facts", "reconcile_bronze_gold"):
            if not any(row["unique_id"].startswith(f"test.my_dbt_project.{test}") for row in results):
                raise RuntimeError(f"Missing required test: {test}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
