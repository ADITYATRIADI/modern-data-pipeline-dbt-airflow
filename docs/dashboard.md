# Power BI DirectQuery with PostgreSQL

[Open the Pipeline monitoring report](monitoring.md) for Airflow success rates, task durations and publication freshness.

```mermaid
flowchart LR
    A[DuckDB Gold] --> B{Reconcile}
    B -->|Pass| C[publish_gold]
    C --> D[(PostgreSQL reporting)]
    D --> E[Power BI DirectQuery]
    B -->|Fail| F[Keep previous publication]
```

## Publish the data

Each publication writes a [local recovery backup](recovery.md#storage-and-limits) before committing. Allow space for one copy of the eight pipeline tables per run.

The [Airflow DAG](airflow.md) publishes after reconciliation. For a manual publication after a successful mart build, use the snapshot date printed by dbt. Replace the example date and supply your local environment file if needed.

```powershell
.\venv\Scripts\python.exe -m ingestion.serving --date 2026-12-28 --env-file "./.env"
```

Use a dedicated reporting schema. The publisher needs permission to create and maintain it in database `postgres`. Each run synchronizes changes in `fct_sales`, `fct_transactions`, `mart_daily_sales` and `mart_daily_transactions` together. Do not edit those tables manually. Older publications require an explicit [restore](incremental.md#recovery). Use Snapshot in the views for the published date. In the underlying reporting tables, ingestion_date tracks the last row change.

## Check the latest publication

After the first successful `publish_gold` with monitoring enabled, run this read-only command from the repository root. It works even when DuckDB is busy.

```powershell
.\venv\Scripts\python.exe -m ingestion.serving --status
```

To select the root credential file explicitly, append `--env-file "./.env"`. You can also run these queries in pgAdmin with a role that can read the corresponding reporting objects.

```sql
SELECT * FROM reporting.publication_status;

SELECT publication_id, snapshot_date, published_at AT TIME ZONE 'Asia/Jakarta' AS published_wib,
       sales_rows, transaction_rows, sales_groups, transaction_groups
FROM reporting.publication_history
ORDER BY publication_id DESC LIMIT 10;
```

- **snapshot_date** matches the Snapshot field in the Power BI tables. **published_wib** records when PostgreSQL received the validated results. A rerun today can still publish yesterday's snapshot.
- **age_days** compares the snapshot with today's date in Jakarta. Zero means today, one means yesterday and a negative value indicates a future date. Yesterday is expected before the daily 07:00 run finishes. If the snapshot is still old afterward, check the [Airflow task logs](airflow.md).
- **sales_rows** and **transaction_rows** count individual fact records. **sales_groups** counts daily sales summaries. **transaction_groups** counts daily summaries by status.

Each successful publication adds one record, including retries that commit again. The latest publication ID identifies what was last published, even after a backfill. A failed transaction leaves both history and reports unchanged. Earlier runs are not reconstructed. The timestamp measures publication, not when Desktop refreshed a visual.

## Open the report

Install Power BI Desktop. From the repository root, generate the project once. If the folder already exists, only open the report.

```powershell
.\venv\Scripts\python.exe -m ingestion.create_powerbi
Invoke-Item .\data\PowerBI-Direct\Daily.pbip
```

1. In Power BI Desktop, select **Database** authentication for `localhost:5432`, database `postgres`. Use a local role with CONNECT, USAGE on `reporting`, and SELECT on `reporting.bi_sales` and `reporting.bi_transactions`. No password is stored in the project.
2. Check **Storage mode → DirectQuery**. Verify the two report pages and the Snapshot column. The model uses PostgreSQL views and never reads the JSON export.
3. Both pages request a five-minute refresh. Check **Format page → Page refresh** in Desktop. If needed, enable fixed interval refresh at five minutes. Interacting with a visual also requests data. The active page can only show changes that have been published. Changing DuckDB alone does not update PostgreSQL.

## Troubleshoot a connection

| Symptom | What to check |
| --- | --- |
| Two projects named Daily | Open `data/PowerBI-Direct/Daily.pbip`. The old `data/PowerBI/Daily.pbip` opens a frozen Import report. Keep a backup of custom visuals before migrating them. The generator leaves existing projects untouched. |
| Unsure which source is active | In **Transform data → Advanced Editor**, check both queries for `PostgreSQL.Database("localhost:5432", "postgres")`. A query using `Json.Document` belongs to the old report. JSON files describing the report layout are normal. |
| We couldn't authenticate | Select **Database** and use the PostgreSQL role and password for this server. If using the same local role as dbt, check `DBT_MY_USER` and `DBT_MY_PASSWORD` in the private environment file. Enter the values without wrapping quotes. Never paste credentials into a query or commit them. |
| Desktop keeps retrying old credentials | Open **File → Options and settings → Data source settings → Global permissions**. Clear permissions only for the affected localhost connection and reconnect. Other reports sharing this connection may ask you to sign in again. |
| Missing view or permission denied | Check that `publish_gold` succeeded and the reader has the grants listed above. Windows uses `localhost:5432`. Airflow inside Docker reaches the same server through `host.docker.internal:5432`. |
| Old snapshot after refresh | Check the latest DAG run and its snapshot date. A failed reconciliation preserves the previous publication. Running `ingestion.build_marts` alone updates DuckDB. Run the publication step above to update PostgreSQL. |

## Explore the pages

[Trace each metric to its source](lineage.md) and inspect its upstream dbt models.

- **Sales** includes date, region and category slicers, total sales, units, line count, average per line, a date trend and category comparison.
- **Transactions** includes date and status slicers, reported amount, successful amount, count, success rate and a status breakdown. Selecting FAILED produces a zero success rate.

Each detail table shows the ingestion date in **Snapshot**. DAX converts integer hundredths back to source units. The source does not specify a currency.
