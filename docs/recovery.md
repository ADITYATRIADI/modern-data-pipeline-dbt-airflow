# Backfill and recovery

[Backup and disaster recovery](backup.md) covers the 02:00 Jakarta backup, 14-day retention and isolated restore by date.

A **backfill** rebuilds a historical day for inspection. A **restore** repairs the current DuckDB warehouse from the backup that matches the latest successful PostgreSQL publication. Neither command writes to PostgreSQL or changes the Power BI report.

```mermaid
flowchart TD
    D[Daily build] --> Q{Quality and reconciliation}
    Q -->|Pass| B[Back up eight tables before publication commits]
    B --> P[(PostgreSQL publication history)]
    P --> R[Manual restore by publication ID and date]
    R --> V{Validate inside DuckDB transaction}
    V -->|Pass| W[(Current warehouse)]
    V -->|Fail| X[Roll back changes]
    A[Manual backfill] --> C{All dates have both Parquet files?}
    C -->|No| F[Stop before building]
    C -->|Yes| G[Build and test each date separately]
    G --> H[(One isolated DuckDB per day)]
```

## Rebuild one day or a range

In PowerShell, start in the repository root with the [local environment](first-report.md) installed. List available sales folders and check for matching transaction folders. Dates refer to ingestion partitions, not business dates. The examples below require the corresponding local files.

```powershell
Get-ChildItem .\data\bronze\sales_data -Directory
Get-ChildItem .\data\bronze\transactions -Directory

# One day
.\venv\Scripts\python.exe -m ingestion.recovery --start 2026-12-28

# Three days, including both endpoints
.\venv\Scripts\python.exe -m ingestion.recovery --start 2026-12-26 --end 2026-12-28
```

The command uses the current dbt code and the Parquet files currently on disk. It cannot recreate missing exports. Avoid running an export for a date while rebuilding that same date. The backfill reads BRONZE_ROOT if set and otherwise uses the project's Bronze folder. It never queries the original PostgreSQL sources.

Each date gets its own profile, dbt target and temporary database. Only validated outputs appear in `data/recovery/runs/<run-id>/YYYY-MM-DD.duckdb`. Open the printed path in DBeaver and try this query.

```sql
SELECT ingestion_date, count(*) AS lines, sum(sales_amount) AS sales
FROM gold.fct_sales
GROUP BY ingestion_date;
```

If a day fails, earlier validated files stay available. Fix the cause and rerun from the failed day through the original end date. Each invocation creates a new run folder. Read `history.jsonl` there for UTC timestamps, dates, outcomes and exception types. Use the command output or Airflow task log for details. A missing terminal event can indicate an interrupted process.

## Run in Airflow

Start the existing [Airflow service](airflow.md). Select **backfill_duckdb_reports** and trigger it manually. Set **start_date** and **end_date** to the same day for a single snapshot. There is no schedule. The task retries the range once after one minute in a fresh folder. After the last failure the [alert service](alerts.md) can send email if enabled. Restart an already running alerts container after upgrading so it recognizes the new DAG name. CLI runs only write local history.

For a failed daily task, inspect its log, correct the cause and clear that task and its downstream tasks in the same daily run. Confirm the original export is still available. If another run has since changed the working tables, rebuild the whole snapshot instead of resuming midway.

## Restore the last published DuckDB snapshot

Use this only to replace the **live** Bronze, Silver and Gold tables. Close DBeaver and stop concurrent writers first. Confirm the publication date before restoring.

```powershell
$envFile = "./.env"
.\venv\Scripts\python.exe -m ingestion.serving --status --env-file $envFile
.\venv\Scripts\python.exe -m ingestion.recovery --restore-latest --env-file $envFile
.\venv\Scripts\python.exe -m ingestion.quality
```

The command reads `reporting.publication_status` under the publication lock. It requires an existing warehouse and a matching local backup in `data/recovery/published/<publication_id>-<date>.duckdb`. Backups begin with the first successful publication after installation. A missing backup stops the restore. There is no automatic fallback to another date.

Restoration replaces the eight pipeline tables in a single DuckDB transaction and checks dates, facts and reconciliation before committing. Other tables such as `demo_phase11` remain in place. The stored dbt audit table still reflects the last dbt run. The read-only quality command checks the restored data directly.

## Storage and limits

Each publication requires disk space for a full copy of the eight tables. A backup write failure blocks the PostgreSQL commit. A later commit failure can leave an unreferenced local file. Only the committed publication ID is eligible for automatic selection. Backfills and backups contain business data and remain under the ignored data directory. There is no automatic deletion. Monitor free space, protect the files, and keep a separate off-machine backup. These local snapshots cannot recover a failed disk or a lost PostgreSQL server.
