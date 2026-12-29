# PostgreSQL to Bronze Parquet

**Start here if you already have both source tables.** For a practice dataset, use [the first report tutorial](first-report.md). When both exports succeed, continue to [Silver and Gold](marts.md).

Run from the repository root in Windows PowerShell with the existing virtual environment. The source is the local `postgres` database on `localhost:5432`. Grant the role schema usage and read access to `sales_data` and `transactions`. Set `DBT_MY_USER`, `DBT_MY_PASSWORD`, and `DBT_MY_SCHEMA` in the ignored root `.env` or in the process environment. Environment variables take precedence.

```powershell
.\venv\Scripts\python.exe -m pip install -r requirements-duckdb.txt
.\venv\Scripts\python.exe -m ingestion.bronze
```

To select the root credential file explicitly, append `--env-file "./.env"` to the second command. No secrets or data files belong in Git.

## Check your source columns

For a new tutorial database, use the [sample SQL and login setup](local-pipeline.md#2-create-a-dedicated-tutorial-login). The exporter reads existing tables. It does not create sample PostgreSQL tables. The downstream models expect these column names.

| Table | Required columns for the reports |
| --- | --- |
| `sales_data` | `Product_ID`, `Sale_Date`, `Sales_Rep`, `Region`, `Sales_Amount`, `Quantity_Sold`, `Product_Category`, `Unit_Cost`, `Unit_Price`, `Customer_Type`, `Discount`, `Payment_Method`, `Sales_Channel`, `Region_and_Sales_Rep` |
| `transactions` | `transaction_id`, `transaction_date`, `customer_id`, `merchant`, `category`, `amount`, `status` |

Use date strings such as `2026-01-01`. The Silver tests expect unique transaction IDs and recognize SUCCESS, FAILED and REFUNDED after trimming and uppercasing.

## Output and reruns

Each run takes a full, read-only snapshot of both tables in one repeatable-read transaction. The folder date is the ingestion date in Jakarta (UTC+7), independent of the transaction date.

```text
data/bronze/sales_data/ingestion_date=YYYY-MM-DD/sales_data.parquet
data/bronze/transactions/ingestion_date=YYYY-MM-DD/transactions.parquet
```

The [incremental exporter](incremental.md) reads records in batches of up to 10,000 and preserves raw names, nulls and values, including date strings. It supports PostgreSQL integer, real, varchar and text. Unsupported types stop the export. DuckDB verifies row counts and PyArrow checks schemas before publication. A same-day rerun replaces each file atomically. The two replacements are separate, so rerun after an interrupted publication. Run only one exporter at a time.

## Inspect a snapshot

In DuckDB, replace the date with one printed by the exporter. Select one partition per table to avoid double counting across daily snapshots.

```sql
select count(*) from read_parquet('data/bronze/sales_data/ingestion_date=YYYY-MM-DD/sales_data.parquet');
select count(*) from read_parquet('data/bronze/transactions/ingestion_date=YYYY-MM-DD/transactions.parquet');
```

Run the exporter manually or through the [reporting DAG](airflow.md). CI uses session-local temporary tables and a temporary output directory. To run that test locally, set `BRONZE_TEST_DSN` for a test database and run `python -m unittest ingestion.test_bronze`.
