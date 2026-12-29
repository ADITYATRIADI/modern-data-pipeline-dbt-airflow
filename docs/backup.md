# Backup and disaster recovery

Use this guide for a damaged database or a missing warehouse file. For a historical rebuild from intact Parquet, use the [backfill guide](recovery.md). The commands here restore **separate copies**. They never replace a live file or drop a database.

## What happens every day

The independent Airflow DAG **backup_warehouse** runs at 02:00 Jakarta time with one retry after five minutes. It starts unpaused on first discovery. Docker and Airflow must be running. There is no automatic replay of every missed date. The final failure goes to the [alert queue](alerts.md). Email also needs the alerts service and SMTP enabled for that environment. New UAT and PROD installations default to email off.

```mermaid
flowchart TD
  A[Airflow at 02:00 WIB] --> B[Dump PostgreSQL source schema and reporting if present]
  B --> C[Copy paired Parquet and SQLite checkpoint]
  C --> D[Copy DuckDB including local schemas]
  D --> E{Verify files and manifest}
  E -->|Pass| F[Publish backup folder]
  F --> G[Expire verified backups aged 14 days or more]
  E -->|Fail| H[Retry and alert on final failure]
```

| Environment | Backup directory | Restored copies |
| --- | --- | --- |
| DEV | data/backups | data/restores |
| UAT | runtime/uat/data/backups | runtime/uat/data/restores |
| PROD | runtime/prod/data/backups | runtime/prod/data/restores |

Each ID starts with the actual creation date in Jakarta. A backup made before 07:00 can contain yesterday's business snapshot. Retention covers today and the preceding 13 calendar days. Expiry runs after a new verified scheduled backup. It skips unrelated directories and damaged bundles and does not prune Phase 13 recovery files or restored copies. Manual creation skips expiry unless you specify `--retention-days 14`.

## Create and verify

Run from the repository root using the project's Python environment. Use pg_dump and pg_restore from the same major version as the server. A newer client can generate settings that older servers reject. The Airflow image already includes the client tools. Close DBeaver connections that have an exclusive DuckDB lock and avoid concurrent exports, builds and publications.

```powershell
$dev = "./.env"
.\venv\Scripts\python.exe -m ingestion.environment dev --env-file $dev backup --create
.\venv\Scripts\python.exe -m ingestion.environment dev --env-file $dev backup --list
.\venv\Scripts\python.exe -m ingestion.environment uat backup --list
.\venv\Scripts\python.exe -m ingestion.environment prod backup --list
```

Replace the example date with an available date or a full ID. A date selects the latest completed folder on that day. Supply the full ID for repeatable recovery. Check the environment, source schemas, Parquet day count and file checksums in manifest.json.

```powershell
$day = "2026-12-29"
.\venv\Scripts\python.exe -m ingestion.environment dev --env-file $dev backup --verify $day
.\venv\Scripts\python.exe -m ingestion.environment dev --env-file $dev backup --restore $day
```

The restore verifies the source and the new copy. Open the printed directory's warehouse.duckdb in DBeaver. Check the snapshot dates and compare counts and totals with a trusted source. An environment without exports can legitimately have zero Parquet days.

```sql
SELECT ingestion_date, count(*) AS sales_lines, sum(sales_amount) AS amount
FROM gold.fct_sales GROUP BY ingestion_date;
SELECT ingestion_date, status, count(*) AS transactions
FROM gold.fct_transactions GROUP BY ingestion_date, status;
```

## Review validation history

Each new validation of an existing restore folder records its result in a separate SQLite file. Both recovery DAGs and the CLI validation command use it. Rechecking the same copy adds a row. Creating a backup or copying files alone does not record a validation.

From the repository root, show the last 20 results in PowerShell, newest first.

```powershell
$dev = "./.env"
.\venv\Scripts\python.exe -m ingestion.environment dev --env-file $dev backup --history
.\venv\Scripts\python.exe -m ingestion.environment uat backup --history
.\venv\Scripts\python.exe -m ingestion.environment prod backup --history
```

For the full history in DBeaver, choose **New Database Connection > SQLite**. Open `data/restore_history.sqlite` for DEV, `runtime/uat/data/restore_history.sqlite` for UAT or `runtime/prod/data/restore_history.sqlite` for PROD after the first validation. Run this query and close any open transaction to avoid blocking new entries.

```sql
SELECT finished_wib, restore_id, result, failed_stage, error_type,
       audited_days, parquet_days, postgres_check
FROM validations
ORDER BY id DESC;
```

| Result | Meaning |
| --- | --- |
| PASS | All requested checks passed. Check postgres_check separately. A file-only run shows not_requested. |
| PARTIAL | No check failed, but reports were empty or some Parquet days lacked audit counts. Airflow can show success. Review the skipped checks before recovery. |
| FAILED | Open the Airflow task log for the failed stage and time. The history stores the error type without the exception message or business rows. |

Times use Jakarta time. Invalid folder IDs, interrupted processes and failures before validation starts may have no entry. A history write failure fails the command. This file stays outside backup and restore folders. The 14-day backup cleanup does not delete it, and previous Airflow runs are not imported.

## Restore in Airflow

Open the Airflow UI for the intended environment. Both recovery DAGs are manual.
Only authorized operators should trigger restores. Use trusted local backups.

1. Find a date in the backup list above or in the successful `backup_warehouse` log.
2. Open **restore_warehouse** and click **Trigger**. Enter `backup_date` as YYYY-MM-DD in Jakarta time. The latest completed backup on that date wins. Use the CLI with a full ID if you need an earlier backup that day.
3. Leave **restore_postgres** off for files only. This includes warehouse.duckdb, postgres.dump and the available Bronze files and checkpoint. In DEV, enable it to also load a fresh PostgreSQL database. UAT and PROD reject this option before copying files.
4. Wait for **restore_isolated** and **validate_restore** to succeed. In the first task log, copy the final folder name (restore ID). It includes an extra suffix beyond the backup ID. The log also names the new database when requested.
5. Open the copy under `data/restores/<restore_id>` (DEV), `runtime/uat/data/restores/<restore_id>` or `runtime/prod/data/restores/<restore_id>`. Run the SQL checks above in DBeaver. The active warehouse and Power BI connection remain unchanged.

To check the same copy again, trigger **validate_restore** with the full folder name in **restore_id**. Enable **check_database** only if you loaded PostgreSQL. This reads the copy's manifest, verifies file hashes and formats, reports DuckDB relation and Parquet day counts and optionally compares the restored PostgreSQL reporting tables with DuckDB Gold.

### Check restored PostgreSQL data

In DEV, enable **restore_postgres** when triggering **restore_warehouse**. The validation task connects to the new recovery database. For a repeat check, use **validate_restore** with the same restore ID and **check_database** enabled. The equivalent CLI option is `--validate-restore <restore_id> --check-database` on the backup command. Leave the option off for file-only restores and for UAT and PROD.

Look for four PASS lines in the task log, one for each pair of `reporting` and `gold` tables. The check compares column names and every value in `fct_sales`, `fct_transactions`, `mart_daily_sales` and `mart_daily_transactions`. Both databases sort the rows first, so physical order can differ and duplicate counts still matter. Large restores may require extra sort time and temporary disk space.

If neither copy contains reports, the comparison logs SKIPPED. Missing tables on one side, differing columns or a row mismatch fail the task. The reported row number refers to sorted order. Check the snapshot dates and publication history before deciding whether to use a different backup. A backup taken between a DuckDB build and PostgreSQL publication may contain two different snapshots. Validation does not repair either copy.

The comparison excludes PostgreSQL source rows, Power BI views and operational history. It checks the source schema exists. It does not prove that the source was current.

### Read the recovery checks

In either Airflow DAG, open the **validate_restore** task log. After the file checks, the task opens the restored DuckDB copy read-only and runs the current [publication checks](data-quality.md). No live tables are required. The same checks run with `python -m ingestion.backup --validate-restore <restore_id>` in the configured environment. The standalone CLI `--restore` and scheduled backup only check file integrity and formats unless you run validation separately.

| Log result | What to do |
| --- | --- |
| PASS | Compare both fact row counts and ingestion dates with the intended recovery point. A backup on December 29 can contain December 28 data. |
| SKIPPED | There are no Bronze, Silver or Gold relations and no Parquet days. The task can succeed without proving that business data exists. Check whether this environment was intentionally empty. |
| Missing materialized restore tables | The copy lacks a required table or contains a view instead. Check the backup date and model version. |
| Data quality failed | Review Silver versus Gold fact differences and Bronze versus Gold daily totals, including quantities, transaction statuses and amounts. Keep the active warehouse unchanged and investigate or try another backup. |

A passing result shows internal consistency. It cannot prove source freshness or detect a mistake shared across all layers.

### Check Parquet history

Both Airflow recovery DAGs run this check on the isolated copy. Open the **validate_restore** task log and find the Parquet history line. For example, `Parquet history: 7 complete days read, 5 matched export counts` means that all 14 files were readable and five days had matching audit records. The other two dates have SKIPPED messages for the audit comparison.

For each date in the backup, the validator requires both sales_data and transactions. It checks the number of dates against the manifest, decodes every file in batches and compares row counts with the Parquet metadata. When available, it also compares both counts with the latest successful export for that date in the restored SQLite audit. A later failed attempt does not replace a successful export.

For a mismatch, inspect the named date and source in the restored copy and compare with the export log. Keep the active warehouse unchanged. Missing audit records do not fail the task, so review skipped dates before recovery. The check covers dates present in the bundle and does not assume a continuous calendar. Only the Bronze snapshot gets a full row comparison. Reading the entire history adds validation time as backups grow. The scheduled backup does not run this additional scan.

### Match Parquet to Bronze

In the **validate_restore** log, look for a PASS line for each of `bronze.sales_data` and `bronze.transactions`. The check reads only the restored files. It uses the single ingestion date shared by the two Bronze tables. For example, a December 29 backup containing December 28 reports uses `bronze/sales_data/ingestion_date=2026-12-28/sales_data.parquet` and the corresponding transactions file.

The check compares column names, order and types, then all rows in both directions. Row order can differ. Duplicate counts must match. A missing row exists in Parquet but is absent from Bronze. An extra row exists in Bronze but is absent from Parquet. A changed value can cause both counts to increase.

If the task fails, check the logged date and confirm that the backup includes both files for that date. Investigate whether ingestion and the warehouse build finished before the backup. Try another verified copy before switching any connection. A warehouse with no reporting tables and no Parquet history still skips business validation.

If validation fails, inspect the task log before retrying. A new restore creates another folder and potentially another database. The 14-day backup policy does not remove these copies. Review them separately after the exercise.

## Restore PostgreSQL to a new database

The default restore only copies the archive. To also load it, use the following command **instead** of the file-only restore. It requires CREATEDB on the selected local server and prints the generated database name. Use only trusted archives. Checksums detect accidental changes but do not authenticate a backup.

```powershell
.\venv\Scripts\python.exe -m ingestion.environment dev --env-file $dev backup --restore $day --new-database
```

The restore uses a fresh database, one transaction and skips original ownership and grants. A failed restore can leave an empty database and the isolated files. The UAT and PROD logins intentionally lack CREATEDB. An administrator can use pgAdmin to restore their postgres.dump into a fresh restricted database with ownership and privileges excluded. Do not grant extra permissions to the pipeline account.

For a real incident, pause writers, preserve the damaged originals and validate the isolated copies first. Review missing changes since the backup. Restore access grants, plan a separate cutover and test application connections before resuming schedules. No automatic cutover is performed.

## Scope and limits

- PostgreSQL includes the configured source schema and reporting when present. Other schemas, cluster roles, passwords, server configuration and external dependencies are outside scope.
- The DuckDB copy includes unrelated local schemas inside the warehouse. Parquet history covers complete sales_data and transactions pairs. The SQLite cache is included when present. Each engine is copied separately. There is no single transaction across all three stores.
- Checks include SHA-256 per file, archive decoding, DuckDB opening, Parquet metadata and SQLite integrity. A successful check does not prove every business rule. Rehearse restores periodically.
- Files contain business data. The data folders are ignored by Git and the bundles are not encrypted by the script. Restrict access and keep an encrypted off-machine copy. Losing this disk can remove both the originals and all local backups.
- Neither Airflow metadata, environment files, Power BI projects nor the Git repository are part of these bundles. Maintain those separately.
