# Modern data pipeline with dbt and Airflow

[![dbt CI](https://github.com/ADITYATRIADI/modern-data-pipeline-dbt-airflow/actions/workflows/dbt-cicd.yml/badge.svg)](https://github.com/ADITYATRIADI/modern-data-pipeline-dbt-airflow/actions/workflows/dbt-cicd.yml)

[![From PostgreSQL to daily reports](docs/pipeline-architecture.svg)](docs/local-pipeline.md)

Follow five sample records from local PostgreSQL to a Power BI report. Airflow schedules the work, dbt transforms the data in DuckDB, and PostgreSQL serves the checked results.

## Start here

| Your goal | First steps | Credentials |
| --- | --- | --- |
| Learn the transformations | [Run the five-row DuckDB tutorial](docs/first-report.md) | None |
| Build the full pipeline | [Install, load sample SQL, run Airflow and verify the reports](docs/local-pipeline.md) | Your own local PostgreSQL login |
| Configure an existing installation | [Where credentials go](docs/local-pipeline.md#3-put-each-credential-in-the-right-place) and [Airflow sign-in](docs/security.md) | Separate logins for PostgreSQL and Airflow |

Start with DEV. On Windows, copy [`.env.example`](.env.example) to `.env` beside `compose.yaml` and edit only the local copy. Keep real credentials out of Git. [UAT and PROD](docs/environments.md) are optional. [Migrate existing Airflow containers](docs/security.md#upgrade-a-running-legacy-installation) before recreating them.

[Architecture](#how-the-reporting-pipeline-works) | [Development and operations](#choose-your-starting-point) | [Public release checklist](docs/public-release.md)

## View the dashboard

[Open the Pipeline monitoring report](docs/monitoring.md) for Airflow success rates, task durations and publication freshness.

Use [Power BI Desktop](docs/dashboard.md) to explore sales by region and category or transactions by status. The [PostgreSQL serving layer](docs/dashboard.md) provides live DirectQuery access to the last published snapshot.

[Check the latest publication](docs/dashboard.md#check-the-latest-publication) to see the snapshot date, publication time in Jakarta and row counts.

## Choose your starting point

| I want to… | Follow this guide | Check your result |
| --- | --- | --- |
| Learn with sample data | [First report](docs/first-report.md) | Two sales lines add up to **24.50** |
| Use existing PostgreSQL tables | [Export the data](docs/bronze.md), then [build reports](docs/marts.md) | Two daily reports in DuckDB |
| Try dbt with a tiny SQL example | [DuckDB quick start](LOCAL-SETUP.md#duckdb-on-windows-or-docker) | Three example tables and four passing tests |
| Schedule daily reports | [Reporting DAG](docs/airflow.md) | Six tasks ending in PostgreSQL publication |
| Try the example DAG | [Airflow on Windows](LOCAL-SETUP.md) | Three linked tasks in the Airflow graph |

## Find a table or column

[Open the searchable data catalog](docs/catalog.md) to compare DuckDB and PostgreSQL column types, business definitions, source models and dbt tests. The [catalog watcher](docs/catalog.md#watch-for-schema-changes) checks for metadata changes every minute, independently of Airflow. Successful publications also refresh the catalog.

## Where does a dashboard number come from?

[View the generated graph](docs/generated/lineage.md) or [enable automatic updates on save](docs/lineage.md#automatic-updates).

[Explore data lineage](docs/lineage.md) to trace the eight Power BI measures, open the interactive dbt graph, or check what a model change affects. Sales uses individual lines for region and category filters. Transactions uses daily summaries by status.

## How the reporting pipeline works

```mermaid
flowchart TD
    A[(Local PostgreSQL<br/>sales_data and transactions)] --> B
    subgraph DAG["Airflow - daily_duckdb_reports"]
      B["1. export_parquet<br/>Save a dated copy of both sources"] --> C["2. bronze<br/>Load the snapshot into DuckDB"]
      C --> D["3. silver<br/>Clean dates, labels and amounts"]
      D --> E["4. gold<br/>Build facts and daily summaries"]
      E --> F{"5. reconcile<br/>Do counts and amounts match?"}
      C -. Original totals .-> F
      F -->|Pass| G["6. publish_gold<br/>Update four tables in one transaction"]
      F -->|Fail| H["Stop and keep the previous publication"]
    end
    G --> I[(Local PostgreSQL<br/>reporting schema)]
    G --> M["Publication history and snapshot age"]
    I --> J[reporting.bi_sales]
    I --> K[reporting.bi_transactions]
    J --> L["Power BI DirectQuery<br/>Sales and Transactions pages"]
    K --> L
```

**When does a new sale appear?** The next successful [Airflow run](docs/airflow.md) publishes the snapshot. Refresh the active page in [Power BI](docs/dashboard.md) to see it. The source and reporting tables share one local PostgreSQL database. Power BI reads only the reporting views.

[Inspect the first five tasks by source](docs/pipeline-architecture.svg) to see which files feed each model.

With real data, the [Python exporter](ingestion/bronze.py) reads PostgreSQL and writes one **Parquet** file per source for the day. The [sample tutorial](docs/first-report.md) creates these files directly. Both paths then use the same dbt models.

**DuckDB** stores the results in one file, `data/warehouse.duckdb`. **dbt** runs SQL files called *models* in dependency order, then checks the results. Inside the database, three schemas group tables by purpose.

| Schema | What changes? | Table to inspect |
| --- | --- | --- |
| **Bronze** | Load one day's complete copy of each source. Keep original values. | `bronze.sales_data` |
| **Silver** | Convert date strings to dates, trim spaces and standardize amounts. | `silver.stg_sales_data` |
| **Gold** | Keep individual records in fact tables, then summarize them in daily reports called marts. | `gold.mart_daily_sales` |

The build picks the latest date with **both** source files. Each daily copy contains the full source history. Adding every copy together would count old sales again.

### Why check the totals?

A daily report can have fewer rows than its source. For example, **1,000 sales lines across 340 dates** become 340 report rows. The final task adds up the line counts across those dates. It expects 1,000 and checks the sales amount too. The same check runs separately for transactions.

[See the four checks, a worked example and the files behind each task](docs/airflow.md#follow-the-data-through-the-code).

### What changes on the next run?

The exporter reuses unchanged records and writes complete daily files. The final check compares sales by day and transactions by day and status, so a difference on Monday cannot cancel one on Tuesday. [Learn how to read the export audit log](docs/incremental.md).

## Read your first report

[![Two sales lines of 12.25 each become four units sold and 24.50 in total sales on January 1.](docs/sales-example.svg)](docs/sales-example.svg)

The **sale date** tells you when the sale happened. The **ingestion date** tells you when the pipeline copied it. The sales report uses the sale date. A line can contain multiple units, so the example has two lines and four units.

After building the reports, open `data/warehouse.duckdb` in a DuckDB client and run these queries. The [tutorial](docs/first-report.md#4-read-the-results) also shows how to run them from PowerShell.

```sql
select sale_date, sales_line_count, units_sold, total_sales_amount
from gold.mart_daily_sales
order by sale_date desc
limit 10;

select transaction_date, status, transaction_count, successful_amount
from gold.mart_daily_transactions
order by transaction_date desc, status
limit 10;
```

The transaction report groups records by day and status. Only `SUCCESS` contributes to `successful_amount`. The sources have no verified common identifier, so the reports stay separate.

## What runs automatically?

[Backup and disaster recovery](docs/backup.md) covers the 02:00 Jakarta backup, 14-day retention and isolated restore by date. View [validation history in DBeaver or PowerShell](docs/backup.md#review-validation-history). Use [Airflow recovery](docs/backup.md#restore-in-airflow) to restore and recheck a copy without changing the active warehouse. [Read the recovery checks](docs/backup.md#read-the-recovery-checks) to confirm fact counts, snapshot dates and daily totals. [Check all restored Parquet dates](docs/backup.md#check-parquet-history) against available export counts. [Match restored Parquet to Bronze](docs/backup.md#match-parquet-to-bronze) for the same ingestion day. In DEV, [compare restored PostgreSQL and DuckDB rows](docs/backup.md#check-restored-postgresql-data) before reconnecting reports.

[Rebuild historical snapshots or restore DuckDB](docs/recovery.md). The daily publisher now saves a local backup. The separate backfill DAG runs only when triggered.

[Check data quality](docs/data-quality.md) to compare Silver rows with Gold, inspect failed rules in DBeaver and verify a snapshot without publishing it.

[Incremental processing and recovery](docs/incremental.md#phase-11-incremental-gold-and-postgresql) explains how repeated sales, corrections, deleted rows and older snapshots are handled.

[Set up local alerts and optional SMTP email](docs/alerts.md) for failed tasks, overdue snapshots and unusual row counts.

- **Reporting pipeline:** Use [daily_duckdb_reports](docs/airflow.md) for a 07:00 Jakarta schedule, initially paused. You can also run the [export](docs/bronze.md) and [report build](docs/marts.md) manually. The report build runs eight models and thirteen tests, including checks that row counts and totals agree with Bronze.
- **Airflow example:** The current DAG runs three example models on PostgreSQL. Triggering it does not refresh the sales reports. [Optional file watcher](docs/auto-sync.md) updates the graph when you save a model.
- **GitHub Actions:** [CI](.github/workflows/dbt-cicd.yml) tests the examples and pipeline using temporary PostgreSQL tables and synthetic data. Your local files stay on your machine.

## Where to find the code

| Task | Files |
| --- | --- |
| Read PostgreSQL and write dated Parquet files | [bronze.py](ingestion/bronze.py) |
| Choose a complete snapshot and start dbt | [build_marts.py](ingestion/build_marts.py) |
| Follow a record through SQL | [Bronze](lakehouse/bronze) → [Silver](lakehouse/silver) → [Gold](lakehouse/gold) |
| Inspect checks | [Column tests](lakehouse/schema.yml) and [total reconciliation](tests/reconcile_bronze_gold.sql) |
| Understand the two dependency files | [Installation guide](docs/first-report.md#2-install-the-tools) |
| Find the separate scheduling example | [Airflow DAG](dags/dbt_project_dag.py) and [example SQL](models/example) |
