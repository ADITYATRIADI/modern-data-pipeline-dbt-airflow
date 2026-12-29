# Pipeline monitoring in Power BI

Open **Pipeline.pbip** for operations. Keep **Daily.pbip** for business reports. Both use DirectQuery against the local PostgreSQL database.

```mermaid
flowchart LR
    A[Daily and backfill task callbacks] --> E[(reporting.pipeline_events)]
    B[Manual Airflow history import] --> E
    E --> R[Runs]
    E --> T[Tasks]
    H[(Publication history)] --> S[Snapshots]
    V[Existing business views] -. Before first history entry .-> S
```

## Set up the report

From PowerShell at the repository root, start the [Airflow service](airflow.md) if needed. Run the import from the running container. It reads scheduler metadata with the Airflow CLI and initializes the PostgreSQL monitoring objects. The writer needs schema and table creation rights. A report reader needs USAGE on reporting and SELECT on bi_runs, bi_tasks and bi_snapshots.

```powershell
docker exec -w /opt/airflow/dbt pipeline-lab-dev-airflow-1 /home/airflow/dbt-env/bin/python -m ingestion.monitoring
.\venv\Scripts\python.exe -m ingestion.create_powerbi --monitoring
Invoke-Item .\data\PowerBI-Monitoring\Pipeline.pbip
```

Skip generation if the project already exists. The generator protects local edits. Use **Database** authentication for `localhost:5432`, database `postgres`. See the [connection guide](dashboard.md#troubleshoot-a-connection). Use Home > Refresh to query the latest data. Both Power BI projects request five-minute page refresh intervals. Verify the active page settings in Desktop.

## Read the three pages

| Page | What to check |
| --- | --- |
| Runs | Filter by date, DAG and state. Compare completed run durations and review failed run IDs. |
| Tasks | Compare average seconds by task. Filter to reconcile to investigate failed quality checks, then open the corresponding Airflow logs. |
| Snapshots | Compare sales lines, transaction counts and age in Jakarta days. The most recent publication ID in the selection determines the cards, including after a restore. |

Success rate is successful records divided by successful plus failed records within the selected filters. Skipped, pending and upstream-failed records do not enter this denominator. Clear the state slicer to compare outcomes. Times are in Jakarta time. Duration uses elapsed milliseconds converted to seconds. Task history contains one final result per run and task, not every retry.

**A successful backfill does not refresh the dashboard.** Check the Snapshots page for evidence of publication. Before a publication history entry exists, matching snapshot dates from both business views appear with ID 0 and source Existing views. The publication time stays blank and the publication count is zero. No date is inferred if the two views disagree.

## Keep history current

The daily and backfill DAGs record successes and final failures as tasks finish. While a daily run progresses its state is inferred from completed tasks. A new run appears after its first recorded task. Callback timestamps can differ slightly from scheduler timestamps. A failed monitoring write is logged without changing the business result. The existing [email alert](alerts.md) path remains separate.

Repeat the import command after a PostgreSQL outage, a manual state change or an interrupted run. It reconciles changed run end times and imports missing runs still available to Airflow. It retains previously imported runs even when Airflow metadata is removed. The report does not store task logs or connection passwords.

```sql
SELECT "DAG", "State", count(*) AS runs,
       round(avg("Milliseconds") / 1000, 2) AS average_seconds
FROM reporting.bi_runs
GROUP BY 1, 2;

SELECT * FROM reporting.bi_snapshots ORDER BY "Publication ID" DESC LIMIT 5;
```
