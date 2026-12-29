# Incremental exports and data quality

The [reporting DAG](airflow.md) runs six tasks. The exporter reuses unchanged source values. After reconciliation, the final task synchronizes PostgreSQL.

## What happens on a second run?

Imagine a source with 1,000 sales lines. The first run reads all 1,000. If you run it again without changes, the exporter checks every row signature and downloads **zero detail rows**. Both runs produce a complete 1,000-line Parquet file. Existing dbt models can still read a single date.

```mermaid
flowchart TD
    A[Read row signatures and occurrence counts] --> B{Seen this row before?}
    B -->|Yes| C[Reuse its cached values]
    B -->|No| D[Read its values from PostgreSQL]
    C --> E[Apply current counts and remove deleted rows]
    D --> E
    E --> F[Validate both daily Parquet files]
    F --> G[Publish files and commit export checkpoint]
    G --> H[Build Bronze, Silver and Gold]
    H --> I[Compare each day and transaction status]
```

Neither table has an update timestamp. A sale date would miss corrections to older sales. The exporter uses a local **checkpoint** instead. It records the last successful export ID, Jakarta day and column types per source, together with a cache of row values and their occurrence counts.

- PostgreSQL scans the sources in one read-only snapshot. It sends SHA-256 signatures of JSON rows and the number of copies of each row. A second query fetches new values. A changed row counts as one removal and one addition.
- Identical sales lines are legitimate. A third copy of an existing line increases the count without downloading that line again. Blank, null or repeated transaction IDs after trimming stop publication.
- A new column layout triggers a full load for that source if its types are supported. More than 10,000 new signatures trigger a full transfer to bound the query parameter size.
- The optimization reduces repeat transfers of wide rows. Source scans, daily Parquet writes and dbt table builds still process the full snapshot. Signature traffic can outweigh the savings on small tables.

## Run and inspect

From the repository root, use [the Bronze credentials](bronze.md). If needed, append `--env-file "./.env"` to export commands. Avoid running Windows and Airflow exports at the same time.

```powershell
.\venv\Scripts\python.exe -m ingestion.bronze
.\venv\Scripts\python.exe -m ingestion.bronze --audit
```

The second command reads the ten latest export attempts without connecting to PostgreSQL. Each line includes a run ID, timestamps, date, status and per-source metrics. A successful export does not guarantee a successful report build. Check **reconcile** in Airflow for that.

| Metric | Meaning |
| --- | --- |
| rows | Rows in the complete output file |
| fetched | Detail rows transferred from PostgreSQL, excluding signatures |
| added / removed | Changes in row counts by signature. A forced refresh starts from an empty cache. |
| mode | Full transfer or incremental transfer |

The local SQLite file `data/bronze/_ingestion.sqlite` contains **source data** as well as audit history. Protect it like the Parquet files. Do not commit it. A failed validation rolls back the cache and checkpoint. Abrupt termination can leave a running audit entry. Publication replaces one file at a time, so rerun the export after an interrupted write before building reports.

To rebuild the cache, run `.\venv\Scripts\python.exe -m ingestion.bronze --full-refresh`. This replaces today's files. Historical partitions remain intact.

## Why a matching grand total can still fail

If Monday is overstated by 10 and Tuesday understated by 10, the overall amount still matches. The [reconciliation test](../tests/reconcile_bronze_gold.sql) checks both days individually. It compares sales line counts, units and amounts by sale date, then transaction counts, reported amounts and successful amounts by date and status. It checks the ingestion date as well. Errors that offset within a single group may still go undetected.

## Phase 11: Incremental Gold and PostgreSQL

Suppose yesterday contained two identical sales. Today the source contains only one. After the next successful publication one line remains. Repeating today's run changes no business rows. A correction to a sale from last month is included because the comparison uses row values rather than a cutoff on sale date.

```mermaid
flowchart TD
    A[Complete Parquet snapshot] --> B[Rebuild Bronze and Silver]
    B --> C[Compare Gold rows and copy counts]
    C --> D{Reconcile Bronze and Gold}
    D -->|Fail| E[Keep existing dashboard]
    D -->|Pass| F[Stage all four tables in PostgreSQL]
    F --> G[Apply changes and verify both directions]
    G -->|Mismatch| E
    G -->|Match| H[Commit reporting tables, views and publication history]
    H --> I[Power BI DirectQuery]
```

| Layer | How a rerun works |
| --- | --- |
| DuckDB Gold | The [dbt incremental strategy](../macros/snapshot_diff.sql) compares business columns, removes surplus copies and inserts missing copies using EXCEPT ALL. A new snapshot day also updates ingestion_date on retained Gold rows. |
| PostgreSQL sales facts | Match the complete business row and its number of occurrences. A correction removes one old copy and inserts one corrected copy. |
| PostgreSQL transaction facts | Upsert by transaction_id. Remove absent IDs. |
| PostgreSQL daily marts | Upsert sales by sale_date and transactions by transaction_date plus status. Remove vanished groups. |
| Power BI | The two reporting views expose the publication date as Snapshot, even for rows whose values did not change. |

**Cost and limits.** This reduces writes to persistent reporting tables. Each build still computes the full candidate result and each publication transfers all four tables into temporary staging. The pipeline compares every row, including duplicates and nulls. It needs enough space for staging and sorting. The publisher must be able to create temporary tables and unique indexes. Use a complete snapshot. A partial file can look like intentional deletions.

### Run and verify

The [Airflow DAG](airflow.md) uses this mode by default. The existing Compose Airflow service mounts the model, macro and ingestion folders. Start the existing container to load changes without rebuilding.

For a manual run, pick a date with a complete pair of real exports. In PowerShell from the project root, use the same date for both steps.

```powershell
$day = Get-Date -Format yyyy-MM-dd
.\venv\Scripts\python.exe -m ingestion.build_marts --date $day
if ($LASTEXITCODE) { throw "Build failed" }
.\venv\Scripts\python.exe -m ingestion.serving --date $day --env-file "./.env"
```

Repeat the publication with unchanged data. Look for `deleted=0, inserted_or_updated=0` on each table. Every successful publication still appends a history entry. A mismatch rolls back the PostgreSQL transaction. The DuckDB build is separate.

**Which date should I use?** In DuckDB, ingestion_date is the selected snapshot. In PostgreSQL reporting tables it records the snapshot when that row was last inserted or changed. Do not filter reporting tables by this field to get the current snapshot. Use the full table and read the publication watermark separately.

```sql
SELECT snapshot_date, published_wib, sales_rows, transaction_rows
FROM reporting.publication_status;
```

### Recovery

For historical inspection or local DuckDB repair, use the [isolated backfill and restore commands](recovery.md). The publication override below changes the dashboard.

A snapshot older than the latest committed publication is rejected by default. Same-day corrections are permitted. To rebuild Gold from scratch, append `--full-refresh` to the build command. This is also required after a Gold schema change. Review PostgreSQL schema migrations separately.

To intentionally replace reporting data, append `--full-refresh` to the serving command after a successful build. This bypasses the date guard and replaces all four tables' contents, including when restoring an older snapshot. It still checks reconciliation. Verify the date first because Power BI will show the restored snapshot. Normal scheduling does not pass this flag.
