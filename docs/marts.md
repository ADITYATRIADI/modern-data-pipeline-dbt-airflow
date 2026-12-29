# Build the Silver and Gold tables

[View the pipeline diagram](../README.md#how-the-reporting-pipeline-works) · [Practice with sample data](first-report.md)

## 1. Build the tables

Run [Bronze ingestion](bronze.md) first. From the project root, choose one command. Close database viewers and wait for ingestion to finish before building.

```powershell
.\venv\Scripts\python.exe -m ingestion.build_marts
```

Or run the same build in Docker.

```powershell
docker compose -f compose.duckdb.yaml run --rm --build --entrypoint python duckdb -m ingestion.build_marts
```

## 2. Check which snapshot was loaded

For example, if sales files exist for January 1–3 but transaction files only exist for January 1–2, the build uses January 2 for both sources.

The runner selects the newest ingestion date present for both sources. It skips incomplete pairs and fails if none exists. Append `--date YYYY-MM-DD` to rebuild a specific complete pair. Each successful build rebuilds Bronze and Silver and [synchronizes Gold](incremental.md#phase-11-incremental-gold-and-postgresql) in `data/warehouse.duckdb`. The original Parquet history remains available. Rebuilding an older date also changes the current tables.

## View the report

Follow the [Power BI guide](dashboard.md) to publish the validated snapshot to PostgreSQL and open the DirectQuery report.

## 3. Explore the results

| Schema | Tables | Meaning |
| --- | --- | --- |
| bronze | sales_data, transactions | Local copies of one Parquet snapshot with ingestion_date. Tables keep the database portable between Windows and Docker. |
| silver | stg_sales_data, stg_transactions | Typed dates, trimmed strings, normalized status and decimal amounts. Invalid date casts fail the build. |
| gold | fct_sales, fct_transactions | One row per sales line or transaction. Sales lines have no order identifier, so repeated lines are retained. |
| gold | mart_daily_sales, mart_daily_transactions | Sales by sale date and transactions by transaction date and status. |

The two sources have no verified join key. Keep their totals separate. Sales amount uses the reported amount rounded to cents without reapplying discounts. Successful amount counts SUCCESS only. Refunds and failures remain visible as reported amounts, without assuming a sign or calculating net revenue.

```sql
select * from gold.mart_daily_sales order by sale_date desc limit 10;
select * from gold.mart_daily_transactions order by transaction_date desc, status;
```

The build runs eight models and thirteen tests, including row and amount reconciliation against Bronze. Check the exit status before using outputs because dbt updates tables individually. Standard dbt builds without a snapshot date still run the example models only. For scheduled exports and builds, see the [reporting DAG](airflow.md).
