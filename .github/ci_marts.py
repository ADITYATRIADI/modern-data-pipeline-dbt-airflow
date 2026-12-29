"""Exercise snapshot selection and the full DuckDB build in a disposable CI checkout."""
from contextlib import closing
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

import duckdb


def check_lineage():
    manifest = json.loads(Path("target/lakehouse/manifest.json").read_text(encoding="utf-8"))
    parents = manifest["parent_map"]
    for page, source, endpoint in [
        ("sales", "sales_data", "fct_sales"),
        ("transactions", "transactions", "mart_daily_transactions"),
    ]:
        previous = f"source.my_dbt_project.parquet_snapshot.{source}"
        for model in (f"bronze_{source}", f"stg_{source}", f"fct_{page}", f"mart_daily_{page}"):
            node = f"model.my_dbt_project.{model}"
            assert previous in parents[node], (previous, node)
            previous = node
        exposure = f"exposure.my_dbt_project.powerbi_{page}"
        assert parents[exposure] == [f"model.my_dbt_project.{endpoint}"], parents[exposure]


def main():
    if os.getenv("GITHUB_ACTIONS") != "true":
        raise SystemExit("Run this fixture only in a disposable GitHub Actions checkout")
    Path("data").mkdir(exist_ok=True)
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        sales = duckdb.sql("""
            select 1 Product_ID, '2026-01-01' Sale_Date, ' A ' Sales_Rep,
                'West' Region, 12.25 Sales_Amount, 2 Quantity_Sold,
                'Tools' Product_Category, 3 Unit_Cost, 7 Unit_Price,
                'New' Customer_Type, 0.125 Discount, 'Cash' Payment_Method,
                'Web' Sales_Channel, 'West A' Region_and_Sales_Rep
            from range(2)
        """)
        transactions = duckdb.sql("""
            select i::varchar transaction_id, '2026-01-01' transaction_date,
                'C' customer_id, 'M' merchant, 'Tools' category, 10 amount,
                case i when 0 then ' success ' when 1 then 'FAILED' else 'REFUNDED' end as status
            from range(3) as t(i)
        """)
        for source, rows in [('sales_data', sales), ('transactions', transactions)]:
            for day in (1, 2, 3):
                if day == 3 and source == 'transactions':
                    continue
                folder = root / source / f'ingestion_date=2026-01-0{day}'
                folder.mkdir(parents=True)
                rows.write_parquet(str(folder / f'{source}.parquet'))
        subprocess.run([sys.executable, '-m', 'ingestion.build_marts'], check=True,
                       env={**os.environ, 'BRONZE_ROOT': tmp})
        with duckdb.connect('data/warehouse.duckdb', read_only=True) as db:
            assert db.execute("""
                select ingestion_date::varchar, sales_line_count, total_sales_amount
                from gold.mart_daily_sales
            """).fetchall() == [('2026-01-02', 2, 24.50)]
            assert db.execute("""
                select sum(transaction_count), sum(successful_amount)
                from gold.mart_daily_transactions
            """).fetchone() == (3, 10)

        check_lineage()

        # Pin an older complete pair, just as Airflow pins the export date.
        for stage in ("bronze", "silver", "gold", "reconcile"):
            subprocess.run(
                [sys.executable, "-m", "ingestion.build_marts", "--stage", stage,
                 "--date", "2026-01-01"],
                check=True, env={**os.environ, "BRONZE_ROOT": tmp},
            )
        with duckdb.connect('data/warehouse.duckdb', read_only=True) as db:
            for table in ("mart_daily_sales", "mart_daily_transactions"):
                dates = db.execute(f"select distinct ingestion_date::varchar from gold.{table}").fetchall()
                assert dates == [('2026-01-01',)]

        assert not Path("data/powerbi.json").exists()
        subprocess.run([sys.executable, "-m", "ingestion.create_powerbi"], check=True)
        project = Path("data/PowerBI-Direct")
        assert (project / "Daily.pbip").is_file()
        model = json.loads((project / "Daily.SemanticModel/model.bim").read_text())["model"]
        pages = project / "Daily.Report/definition/pages"
        assert len(list(pages.glob("*/page.json"))) == 2
        for visual in pages.glob("*/visuals/*/visual.json"):
            query = json.loads(visual.read_text())["visual"]["query"]["queryState"]
            for role in query.values():
                for item in role["projections"]:
                    name, field = item["queryRef"].split(".", 1)
                    table = next(t for t in model["tables"] if t["name"] == name)
                    assert field in {f["name"] for f in table["columns"] + table["measures"]}

        assert {t["name"] for t in model["tables"]} == {"Sales", "Transactions"}
        for table in model["tables"]:
            partition, = table["partitions"]
            assert partition["mode"] == "directQuery"
            source = "\n".join(partition["source"]["expression"])
            assert 'PostgreSQL.Database("localhost:5432", "postgres")' in source
            assert f'Schema="reporting",Item="bi_{table["name"].lower()}"' in source
            assert "File.Contents" not in source and "Json.Document" not in source
        for _ in range(2):
            subprocess.run([sys.executable, "-m", "ingestion.serving", "--date", "2026-01-01"], check=True)
        import psycopg2
        with psycopg2.connect(host="127.0.0.1", dbname="postgres", user="postgres") as pg:
            with pg.cursor() as cur:
                cur.execute('select sum("Lines"), sum("Sales cents") from reporting.bi_sales')
                assert cur.fetchone() == (2, 2450)
                cur.execute('select sum("Records"), sum("Successful cents") from reporting.bi_transactions')
                assert cur.fetchone() == (3, 1000)
                cur.execute('select sum("Reported cents") from reporting.bi_transactions where "Status" = %s', ("FAILED",))
                failed_before = cur.fetchone()
                assert failed_before[0] is not None

                cur.execute("SELECT count(*) FROM reporting.publication_history")
                assert cur.fetchone() == (2,)
                cur.execute("""
                    SELECT publication_id, snapshot_date::text, sales_rows, transaction_rows,
                           sales_groups, transaction_groups,
                           age_days = (now() AT TIME ZONE 'Asia/Jakarta')::date - snapshot_date
                    FROM reporting.publication_status
                """)
                latest, = cur.fetchall()
                assert latest[1:] == ("2026-01-01", 2, 3, 1, 3, True)
        status = subprocess.check_output(
            [sys.executable, "-m", "ingestion.serving", "--status"], text=True)
        assert "snapshot_date = 2026-01-01" in status

        subprocess.run([sys.executable, "-m", "ingestion.quality"], check=True)
        with duckdb.connect("data/warehouse.duckdb", read_only=True) as db:
            assert db.execute("select * from analytics_quality.quality_facts").fetchall() == []
        # Corrupt facts without changing any daily totals. Even a forced restore must stop.
        with duckdb.connect("data/warehouse.duckdb") as db:
            db.execute("update gold.fct_sales set region = 'East'")
            db.execute("update gold.fct_transactions set successful_amount = 10 where status = 'FAILED'")
        invalid = subprocess.run(
            [sys.executable, "-m", "ingestion.serving", "--date", "2026-01-01", "--full-refresh"],
            capture_output=True, text=True,
        )
        assert invalid.returncode and "sales_row_differences=4" in invalid.stderr, invalid.stderr
        assert "incorrect_successful_amount=1" in invalid.stderr
        with duckdb.connect("data/warehouse.duckdb") as db:
            db.execute("update gold.fct_sales set region = 'West'")
            db.execute("update gold.fct_transactions set successful_amount = 0 where status = 'FAILED'")

        # Move equal amounts between two statuses. The grand total stays unchanged.
        with duckdb.connect('data/warehouse.duckdb') as db:
            db.execute("""
                update gold.mart_daily_transactions
                set reported_amount = reported_amount +
                    case status when 'FAILED' then 1 when 'REFUNDED' then -1 else 0 end
            """)
        check = subprocess.run(
            [sys.executable, "-m", "ingestion.build_marts", "--stage", "reconcile",
             "--date", "2026-01-01"],
            env={**os.environ, "BRONZE_ROOT": tmp}, capture_output=True, text=True,
        )
        results = json.loads(Path("target/lakehouse/run_results.json").read_text())["results"]
        by_name = {row["unique_id"].split(".")[2]: row for row in results}
        assert by_name["quality_facts"]["status"] == "pass", check.stdout
        failed = by_name["reconcile_bronze_gold"]
        assert check.returncode == 1 and failed["status"] == "fail", check.stdout
        assert failed["failures"] == 4
        blocked = subprocess.run(
            [sys.executable, "-m", "ingestion.serving", "--date", "2026-01-01"],
            capture_output=True, text=True,
        )
        assert blocked.returncode and "Reconciliation failed" in blocked.stderr, blocked.stderr
        with psycopg2.connect(host="localhost", dbname="postgres", user="postgres") as pg:
            with pg.cursor() as cur:
                cur.execute('select sum("Reported cents") from reporting.bi_transactions where "Status" = %s', ("FAILED",))
                assert cur.fetchone() == failed_before
                cur.execute("SELECT count(*), max(publication_id) FROM reporting.publication_history")
                assert cur.fetchone() == (2, latest[0])

        # Correct a historical amount, remove an ID, add one and remove one copy of a sale.
        day = "2026-01-02"
        sales.limit(1).write_parquet(str(root / "sales_data/ingestion_date=2026-01-02/sales_data.parquet"))
        changed = transactions.filter("transaction_id <> '2'").project(
            "* replace (case when transaction_id='0' then 15 else amount end as amount)"
        ).union(transactions.filter("transaction_id='2'").project(
            "* replace ('3' as transaction_id, 'FAILED' as status)"
        ))
        changed.write_parquet(str(root / "transactions/ingestion_date=2026-01-02/transactions.parquet"))
        build = [sys.executable, "-m", "ingestion.build_marts", "--date"]
        publish = [sys.executable, "-m", "ingestion.serving", "--date"]
        env = {**os.environ, "BRONZE_ROOT": tmp}
        subprocess.run([*build, day], env=env, check=True)
        subprocess.run([*publish, day], check=True)
        with psycopg2.connect(host="localhost", dbname="postgres", user="postgres") as pg:
            with pg.cursor() as cur:
                cur.execute('select "Lines", "Snapshot"::text from reporting.bi_sales')
                assert cur.fetchall() == [(1, day)]
                cur.execute("select transaction_id, amount from reporting.fct_transactions order by 1")
                assert cur.fetchall() == [("0", 15), ("1", 10), ("3", 10)]
                cur.execute("select count(*) from reporting.mart_daily_transactions")
                assert cur.fetchone() == (2,)
        retry = subprocess.check_output([*publish, day], text=True)
        assert retry.count("deleted=0, inserted_or_updated=0") == 4, retry
        # Same-day retry with a second identical sale must add only the missing copy.
        sales.write_parquet(str(root / "sales_data/ingestion_date=2026-01-02/sales_data.parquet"))
        subprocess.run([*build, day], env=env, check=True)
        added = subprocess.check_output([*publish, day], text=True)
        assert "fct_sales: deleted=0, inserted_or_updated=1" in added, added
        subprocess.run([*build, "2026-01-01", "--full-refresh"], env=env, check=True)
        older = subprocess.run([*publish, "2026-01-01"], capture_output=True, text=True)
        assert older.returncode and "Snapshot older" in older.stderr, older.stderr
        subprocess.run([*publish, "2026-01-01", "--full-refresh"], check=True)
        with psycopg2.connect(host="localhost", dbname="postgres", user="postgres") as pg:
            with pg.cursor() as cur:
                cur.execute('select "Lines", "Snapshot"::text from reporting.bi_sales')
                assert cur.fetchall() == [(2, "2026-01-01")]

        # Recovery must not write to the live warehouse during a historical rebuild.
        recovery = [sys.executable, "-m", "ingestion.recovery"]
        incomplete = subprocess.run([*recovery, "--start", "2026-01-02", "--end", "2026-01-03"],
                                    env=env, capture_output=True, text=True)
        assert incomplete.returncode and "Incomplete Parquet pairs" in incomplete.stderr
        runs = Path("data/recovery/runs")
        before = set(runs.iterdir())
        subprocess.run([*recovery, "--start", "2026-01-01", "--end", "2026-01-02"],
                       env=env, check=True)
        run, = set(runs.iterdir()) - before
        for day in ("2026-01-01", "2026-01-02"):
            with duckdb.connect(str(run / f"{day}.duckdb"), read_only=True) as db:
                assert db.execute("select distinct ingestion_date::varchar from gold.fct_sales").fetchall() == [(day,)]
        events = [json.loads(line)["status"] for line in (run / "history.jsonl").read_text().splitlines()]
        assert events == ["planning", "building", "validated", "building", "validated", "completed"]
        with duckdb.connect("data/warehouse.duckdb") as db:
            assert db.execute("select distinct ingestion_date::varchar from gold.fct_sales").fetchall() == [("2026-01-01",)]
            db.execute("create table main.keep_me as select 42 as id")
            db.execute("delete from gold.fct_sales")
        subprocess.run([*recovery, "--restore-latest"], check=True)
        with duckdb.connect("data/warehouse.duckdb", read_only=True) as db:
            assert db.execute("select * from main.keep_me").fetchall() == [(42,)]
            assert db.execute("select count(*) from gold.fct_sales").fetchone() == (2,)
        subprocess.run([sys.executable, "-m", "ingestion.quality"], check=True)

        # Use simulated Airflow CLI responses. A second sync must not duplicate finished runs.
        subprocess.run([sys.executable, "-m", "ingestion.create_powerbi", "--monitoring"], check=True)
        project = Path("data/PowerBI-Monitoring")
        model = json.loads((project / "Pipeline.SemanticModel/model.bim").read_text())["model"]
        pages = project / "Pipeline.Report/definition/pages"
        assert len(list(pages.glob("*/page.json"))) == 3
        assert len(list(pages.glob("*/visuals/*/visual.json"))) == 30
        bindings = {t["name"]: {c["name"] for c in t["columns"] + t["measures"]} for t in model["tables"]}
        for visual in pages.glob("*/visuals/*/visual.json"):
            for role in json.loads(visual.read_text())["visual"]["query"]["queryState"].values():
                for item in role["projections"]:
                    entity, field = item["queryRef"].split(".", 1)
                    assert field in bindings[entity]
        sys.path.insert(0, str(Path.cwd()))
        from ingestion.monitoring import record, sync

        def fixture(*args):
            row = dict(start_date="2026-01-01T01:00:00Z", end_date="2026-01-01T01:00:03Z", state="failed")
            return [dict(row, run_id="sample")] if args[0] == "dags" else [dict(row, task_id="reconcile")]

        with closing(psycopg2.connect(host="localhost", dbname="postgres", user="postgres")) as pg:
            sync(pg, fixture)
            sync(pg, fixture)
            with pg.cursor() as cur:
                for t in model["tables"]:
                    assert t["partitions"][0]["mode"] == "directQuery"
                    cur.execute("select * from reporting.bi_" + t["name"].lower())
                    assert {c["name"] for c in t["columns"]} <= {d.name for d in cur.description}
                cur.execute('select "State", "Milliseconds" from reporting.bi_runs')
                assert cur.fetchall() == [("failed", 3000)] * 2
                cur.execute("select count(*) from reporting.bi_tasks")
                assert cur.fetchone() == (2,)
                cur.execute("select count(*) from reporting.bi_snapshots")
                assert cur.fetchone()[0] == 6
            for _ in range(2):
                record(pg, "backfill_duckdb_reports", "callback", "rebuild_snapshots", "success",
                       "2026-01-01T01:00:00Z", "2026-01-01T01:00:03Z", "2026-01-01T01:00:00Z")
            with pg.cursor() as cur:
                cur.execute("select count(*) from reporting.pipeline_events where run='callback' and state='success'")
                assert cur.fetchone() == (2,)

        # Publication generates a local dictionary without row samples or the dbt profile.
        catalog_file = Path("data/catalog/index.html")
        def read_catalog():
            html = catalog_file.read_text(encoding="utf-8")
            items = json.loads(html.split('id="catalog">')[1].split('</script>')[0])
            return {item["name"]: item for item in items}

        objects = read_catalog()
        assert "gold.fct_sales" in objects and "reporting.bi_sales" in objects
        fields = {field[0]: field for field in objects["silver.stg_transactions"]["columns"]}
        assert "unique" in fields["transaction_id"][3]
        assert fields["amount"][1].startswith("DECIMAL")
        assert "West A" not in catalog_file.read_text(encoding="utf-8")
        subprocess.run([sys.executable, "-m", "ingestion.catalog"], check=True)
        objects = read_catalog()
        subprocess.run([sys.executable, "-m", "ingestion.validate_catalog"], check=True)
        assert "reporting.bi_tasks" in objects
        assert not [field for obj in objects.values() for field in obj["columns"] if field[2] == "Needs description"]

        # Restore into an independent, disposable database in the hosted CI service.
        import shutil
        import sqlite3
        from datetime import timedelta
        from ingestion import backup
        for name in backup.SOURCES:
            day_path = Path(name) / "ingestion_date=2026-01-01"
            shutil.copytree(root / day_path, Path("data/bronze") / day_path)
        with closing(sqlite3.connect("data/bronze/_ingestion.sqlite")) as cache:
            cache.execute("CREATE TABLE audit(run_id integer, status text)")
            cache.commit()
        command = [sys.executable, "-m", "ingestion.backup"]
        subprocess.run([*command, "--create"], check=True)
        bundle, = backup.bundles(backup.ROOT)
        info = backup.verify(bundle)
        assert info["parquet_days"] == 1
        result = subprocess.check_output([*command, "--restore", bundle.name[:10], "--new-database"], text=True)
        target = result.split("New recovery database: ")[1].splitlines()[0]
        assert target.startswith("restore_dev_")
        with closing(psycopg2.connect(host="localhost", dbname=target, user="postgres")) as restored:
            with restored.cursor() as cur:
                cur.execute("select count(*) from reporting.fct_sales")
                assert cur.fetchone() == (2,)
        restored_file, = Path("data/restores").glob("*/warehouse.duckdb")
        with duckdb.connect(str(restored_file), read_only=True) as copy:
            assert copy.execute("select count(*) from gold.fct_sales").fetchone() == (2,)
        key = result.strip().splitlines()[-1]
        assert key == restored_file.parent.name
        subprocess.run([*command, "--validate-restore", key, "--check-database"], check=True)
        assert subprocess.run([*command, "--validate-restore", "../" + key], capture_output=True).returncode != 0
        # Change only the disposable restore, keeping the same row count.
        with closing(psycopg2.connect(host="localhost", dbname=target, user="postgres")) as restored:
            with restored.cursor() as cur:
                cur.execute("UPDATE reporting.fct_sales SET region = 'changed in CI'")
                restored.commit()
        mismatch = subprocess.run([*command, "--validate-restore", key, "--check-database"],
                                  capture_output=True, text=True)
        assert mismatch.returncode != 0 and "Restored row mismatch: reporting.fct_sales" in mismatch.stderr, mismatch.stderr
        subprocess.run([*command, "--validate-restore", key], check=True)
        # Test restored raw inputs without changing the backup or the live files.
        raw = restored_file.parent / "bronze/sales_data/ingestion_date=2026-01-01/sales_data.parquet"
        original = raw.read_bytes()
        with duckdb.connect(str(restored_file), read_only=True) as copy:
            for replacement, message in [
                (None, "Missing restored Parquet"),
                (sales.limit(1), "0 missing and 1 extra"),
                (sales.project("* REPLACE ('East' AS Region)"), "2 missing and 2 extra"),
                (sales.project("Product_ID"), "schema mismatch"),
            ]:
                raw.unlink()
                if replacement is not None:
                    replacement.write_parquet(str(raw))
                try:
                    backup.check_restored_parquet(copy, restored_file.parent)
                except ValueError as error:
                    assert message in str(error), error
                else:
                    raise AssertionError("Accepted mismatched restored Parquet")
                raw.write_bytes(original)
            backup.check_restored_parquet(copy, restored_file.parent)
        # Historical files may predate the audit or have multiple attempts.
        with TemporaryDirectory() as fixture:
            history = Path(fixture).resolve()
            bronze = history / "bronze"
            for name, rows in [("sales_data", sales), ("transactions", transactions)]:
                for day in ("2025-12-31", "2026-01-01"):
                    path = bronze / name / f"ingestion_date={day}" / f"{name}.parquet"
                    path.parent.mkdir(parents=True)
                    rows.write_parquet(str(path))
            backup.check_parquet_history(history, 2)
            with closing(sqlite3.connect(bronze / "_ingestion.sqlite")) as cache:
                cache.execute("CREATE TABLE audit(run_id INTEGER PRIMARY KEY, day TEXT, status TEXT, details TEXT)")
                for status, count in [("success", 1), ("success", 2), ("failed", 0)]:
                    stats = {"sales_data": {"rows": count}, "transactions": {"rows": 3}}
                    cache.execute("INSERT INTO audit(day,status,details) VALUES ('2025-12-31',?,?)",
                                  (status, json.dumps(stats)))
                cache.commit()
            backup.check_parquet_history(history, 2)
            old = bronze / "sales_data/ingestion_date=2025-12-31/sales_data.parquet"
            for days, reason in [(1, "day count"), (2, "Export audit count mismatch"), (2, "Missing restored")]:
                if days == 2:
                    old.unlink()
                    if reason.startswith("Export"):
                        sales.limit(1).write_parquet(str(old))
                try:
                    backup.check_parquet_history(history, days)
                except ValueError as error:
                    assert reason in str(error), error
                else:
                    raise AssertionError(f"Expected {reason}")
        # A consistent archive can still contain incorrect business data.
        with duckdb.connect(":memory:") as empty:
            backup.check_restored_reports(empty, 0)
            empty.execute("CREATE SCHEMA gold")
            empty.execute("CREATE TABLE gold.fct_sales(id INTEGER)")
            try:
                backup.check_restored_reports(empty, 0)
            except ValueError as error:
                assert "Missing materialized" in str(error)
            else:
                raise AssertionError("Accepted an incomplete restore")
        for statement, reason in [
            ("UPDATE gold.mart_daily_sales SET total_sales_amount = total_sales_amount + 1", "Reconciliation failed"),
            ("DELETE FROM gold.fct_sales", "empty_sales_snapshot"),
        ]:
            with duckdb.connect(str(restored_file)) as altered:
                altered.execute(statement)
            manifest = restored_file.parent / "manifest.json"
            meta = json.loads(manifest.read_text())
            meta["files"] = backup.inventory(restored_file.parent)
            manifest.write_text(json.dumps(meta))
            failed = subprocess.run([*command, "--validate-restore", key], capture_output=True, text=True)
            assert failed.returncode != 0 and reason in failed.stderr, failed.stderr
        (restored_file.parent / "unexpected.txt").write_text("tampered")
        damaged = subprocess.run([*command, "--validate-restore", key], capture_output=True, text=True)
        assert damaged.returncode != 0 and "integrity failure" in damaged.stderr
        output = subprocess.check_output([*command, "--history"], text=True)
        attempts = [json.loads(line) for line in output.splitlines()]
        assert len(attempts) == 6 and all(row["restore_id"] == key for row in attempts)
        assert attempts[0]["failed_stage"] == "integrity"
        assert attempts[0]["error_type"] == "ValueError"
        assert attempts[1]["failed_stage"] == "duckdb_reports"
        assert attempts[3]["postgres_check"] == "not_requested"
        assert attempts[4]["result"] == "FAILED" and attempts[4]["failed_stage"] == "postgres"
        assert attempts[4]["postgres_check"] == "failed"
        assert attempts[5]["result"] == "PARTIAL" and attempts[5]["postgres_check"] == "passed"
        assert attempts[5]["audited_days"] == 0 and attempts[5]["parquet_days"] == 1
        # Never remove the only good copy, unverified bundles or unrelated folders.
        today = backup.datetime.now(backup.WIB).date()
        for age in (13, 14, 15):
            old = bundle.with_name(str(today - timedelta(days=age)) + bundle.name[10:])
            shutil.copytree(bundle, old)
            (old / "manifest.json").write_text(json.dumps({**info, "id": old.name}))
            if age == 15:
                (old / "postgres.dump").write_bytes(b"truncated")
                bad = subprocess.run([*command, "--verify", old.name], capture_output=True)
                assert bad.returncode != 0
        backup.prune(backup.ROOT, bundle, 14, today)
        ages = {(today - backup.date.fromisoformat(p.name[:10])).days for p in backup.bundles(backup.ROOT)}
        assert ages == {0, 13, 15}, ages


if __name__ == '__main__':
    main()
