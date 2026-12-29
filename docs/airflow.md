# Schedule the daily reports

[Backup and disaster recovery](backup.md) covers the 02:00 Jakarta backup, 14-day retention and isolated restore by date.

Use this guide for real PostgreSQL sources. The [sample exercise](first-report.md) works without Airflow. The reporting DAG exports today's source data and updates the current DuckDB snapshot, so keep the sample exercise in its own folder.

## 1. Prepare the source

Start PostgreSQL on Windows and Docker Desktop with Linux containers. Check the [required source columns](bronze.md#check-your-source-columns). The role needs read access to both tables in the same schema. From the repository root, configure the ignored `.env` file as shown in [local setup](../LOCAL-SETUP.md#2-configure-local-credentials).

## 2. Start Airflow

For existing containers, [migrate the metadata first](security.md#upgrade-a-running-legacy-installation).

```powershell
docker compose -p pipeline-lab-dev up -d --build airflow
docker compose -p pipeline-lab-dev exec airflow airflow dags list
```

For an explicit root credential file, use `docker compose --env-file "./.env" -p pipeline-lab-dev` as the prefix for every Compose command. Only one container can use port 8080. [Sign in with the local operator or reader account](security.md).

## 3. Test once or enable the schedule

Wait until [Airflow](http://localhost:8080) lists the reporting DAG. Choose **daily_duckdb_reports** for reporting. **my_dbt_project_dbt** runs the three example models only.

To test the full pipeline while paused, run the following command. It writes real output. Close DuckDB viewers and avoid concurrent manual builds.

```powershell
docker compose -p pipeline-lab-dev exec airflow airflow dags test daily_duckdb_reports
```

To schedule reports, unpause the DAG. It runs daily at **07:00 Asia/Jakarta** while Airflow and PostgreSQL are available. Check **Next run** before triggering an extra run. Historical catchup is off. This is a local setup, so the computer must be awake.

[![Daily reporting DAG with both source tables and the final Bronze to Gold comparison](pipeline-architecture.svg)](pipeline-architecture.svg)

The export passes its actual Jakarta date to every downstream task. A retry cannot silently switch to a newer partition. A new export on the same day replaces that day's files. One active run and sequential tasks keep DuckDB writes separate. Each failed task retries once after one minute.

## Manual historical runs

Use [backfill_duckdb_reports](recovery.md#run-in-airflow) for a date range without changing the live warehouse. The daily DAG still has six tasks.

## Dashboard refresh

[Set up local alerts and optional SMTP email](alerts.md) for failed tasks, overdue snapshots and unusual row counts.

After **reconcile**, **publish_gold** synchronizes changes in all four reporting tables in one PostgreSQL transaction. Open the [Power BI DirectQuery project](dashboard.md). The DAG no longer exports JSON.

## 4. Check results

Open **Graph** and inspect each task log. Only use the [report queries](marts.md#3-explore-the-results) after reconciliation succeeds. Tables update individually and failed runs can leave partial results. Check the date in the output using this DuckDB query.

```sql
select ingestion_date, sum(sales_line_count) as source_rows
from gold.mart_daily_sales group by ingestion_date;
```

If export fails, verify both source tables and Docker access to Windows PostgreSQL. For a file lock, disconnect other DuckDB clients before retrying. After fixing source data, run the full pipeline again. Use `docker compose -p pipeline-lab-dev stop` to retain local Airflow history. Airflow stores metadata and task logs in the project's named volume. Avoid deleting volumes when stopping services. Parquet files and DuckDB remain under `data/`.

## Follow the data through the code

Start with [reporting_dag.py](../dags/reporting_dag.py) for the task order. The first task sends the export date to the next four tasks. [build_marts.py](../ingestion/build_marts.py) uses that date and the task name to choose the dbt models or test.

| Task | Code to open | What to check |
| --- | --- | --- |
| 1. `export_parquet` | [Python exporter](../ingestion/bronze.py) | Both PostgreSQL tables have a Parquet file under the same `ingestion_date=YYYY-MM-DD` partition. |
| 2. `bronze` | [Snapshot reader](../macros/bronze_snapshot.sql) and [Bronze SQL](../lakehouse/bronze) | DuckDB loads the selected files as `bronze.sales_data` and `bronze.transactions`. |
| 3. `silver` | [Sales cleaning](../lakehouse/silver/stg_sales_data.sql), [transaction cleaning](../lakehouse/silver/stg_transactions.sql) and [column tests](../lakehouse/schema.yml) | Dates and amounts have consistent types. Transaction IDs are unique and statuses are valid. |
| 4. `gold` | [Sales facts](../lakehouse/gold/fct_sales.sql) → [daily sales](../lakehouse/gold/mart_daily_sales.sql) and [transaction facts](../lakehouse/gold/fct_transactions.sql) → [daily transactions](../lakehouse/gold/mart_daily_transactions.sql) | Sales are grouped by day. Transactions are grouped by day and status. |
| 5. `reconcile` | [Bronze-to-Gold test](../tests/reconcile_bronze_gold.sql) | dbt compares each reporting group and runs [eight fact checks](data-quality.md) before publication. |
| 6. `publish_gold` | [PostgreSQL publisher](../ingestion/serving.py) | Both reporting views reflect the validated snapshot. |

### How to read the reconciliation test

The [export audit](incremental.md) tells you how much source data changed. Reconciliation checks whether that snapshot reached the reports correctly. For each ingestion date the test groups Bronze rows to match the Gold reports.

| Report | Grouping | Checks |
| --- | --- | --- |
| Sales | Sale date | Number of lines, units sold and total reported sales rounded to cents per line |
| Transactions | Transaction date and normalized status | Count, reported amount and amount from successful transactions |

For example, 1,000 sales lines across 340 days produce 340 daily groups. Each day's counts and amounts must match. The test uses `EXCEPT ALL` in both directions to flag missing, extra or incorrect groups. A wrong amount usually produces two rows, one expected and one actual. Zero differences means success.

Reported amounts include failures and refunds. Successful amounts count only SUCCESS. Opposing errors within one group can still cancel each other out.
