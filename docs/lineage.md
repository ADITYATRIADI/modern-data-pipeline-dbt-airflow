# Trace a Power BI number to its source

Start at a blue page and follow the arrows backward. Solid arrows carry data. Dotted arrows show checks that must pass before either page receives a new snapshot.

```mermaid
flowchart TD
    S[(PostgreSQL sales_data)] --> SP[sales_data.parquet]
    T[(PostgreSQL transactions)] --> TP[transactions.parquet]
    subgraph DB["DuckDB - dbt"]
      SP --> SB[bronze.sales_data] --> SS[silver.stg_sales_data] --> SF[gold.fct_sales]
      TP --> TB[bronze.transactions] --> TS[silver.stg_transactions] --> TF[gold.fct_transactions]
      SF --> SM[gold.mart_daily_sales]
      TF --> TM[gold.mart_daily_transactions]
      SB -.-> R{Reconcile}
      TB -.-> R
      SM -.-> R
      TM -.-> R
    end
    subgraph PG["PostgreSQL - reporting"]
      SF --> PS[fct_sales] --> VS[bi_sales]
      SM --> MS[mart_daily_sales]
      TF --> FT[fct_transactions]
      TM --> PT[mart_daily_transactions] --> VT[bi_transactions]
    end
    R -. Gate publication .-> PG
    VS --> A[Power BI - Sales]
    VT --> B[Power BI - Transactions]
    classDef page fill:#164c85,color:#fff,stroke:#164c85
    class A,B page
```

**Example.** A change to `Sales_Amount` affects Total sales and Average per line. A change to `mart_daily_sales` can block publication if the totals differ, even though the Sales visuals read `fct_sales`. Both pages keep the previous publication if the [reconciliation test](../tests/reconcile_bronze_gold.sql) fails.

## Automatic updates

[Open the generated dbt diagram](generated/lineage.md) for the current model dependencies. The graph follows dbt sources, refs and exposures. The overview above also describes external PostgreSQL objects and the publication gate. Review that overview and the measure definitions manually when Python, SQL outside dbt or DAX changes.

### Start the watcher once

Start Docker Desktop and run these commands from the repository root. Use the same Compose project name and environment file as Airflow. Omit `--env-file` if the repository has its own `.env`.

```powershell
docker compose --env-file "./.env" -p pipeline-lab-dev up -d lineage
docker compose --env-file "./.env" -p pipeline-lab-dev logs -f lineage
```

Wait for **Updated dbt Docs and the lineage diagram**. Ctrl+C exits the log view. The service continues running. It uses a separate container with placeholder credentials and never runs a build against the warehouse.

1. Save a dbt model, macro, test, schema or project configuration file. The service checks the mounted files every three seconds and waits for edits to settle.
2. After generation finishes, refresh the browser tab. A parsing error leaves the last successful graph available. Correct the file and the service will retry.
3. Commit `docs/generated/lineage.md` alongside your changes if the graph changed. The local HTML stays under ignored `target/`. GitHub Actions rebuilds the graph in its run summary and checks that the committed diagram matches. The workflow has read-only repository access.

The watcher uses the Compose checkout and Docker profile. To stop it, use the same Compose prefix with `stop lineage`. Restart it after editing the watcher script itself.

### Open the interactive graph on Windows

```powershell
Invoke-Item .\target\lineage\static_index.html
```

Without Docker, install the [virtual environment](first-report.md#2-install-the-tools) and run `.\venv\Scripts\python.exe -m ingestion.lineage --watch` in a separate terminal. Omit `--watch` for a single refresh. Use one writer at a time.

1. Find `fct_sales` in dbt Docs and open its lineage graph. Follow its upstream models to the Parquet source.
2. Inspect the downstream branches to `mart_daily_sales` and `powerbi_sales`. For Transactions, the exposure follows `mart_daily_transactions`. An exposure is a named consumer of a dbt model.
3. The generator uses the current date to enable lakehouse models for parsing. It skips database catalog queries and compilation, so no snapshot files or running Airflow instance are required. Keep the generated HTML local because it contains project metadata and SQL.

The interactive graph shows **declared dependencies**. The [source and exposure definitions](../lakehouse/lineage.yml) mark the boundaries of dbt. The source nodes represent dated files, not PostgreSQL tables. Bronze reads them through [bronze_snapshot](../macros/bronze_snapshot.sql). The HTML does not discover external SQL or inspect a running Power BI session. The diagram above adds those external steps explicitly. To check a particular publication, see [publication history](dashboard.md#check-the-latest-publication).

## Trace the eight measures

All measures respect the current page filters. The PostgreSQL views convert amounts to integer cents. Power BI divides monetary totals by 100.

| Page | Measure | Input and calculation |
| --- | --- | --- |
| Sales | Total sales | Sum of `Sales_Amount` from each sales line |
| Sales | Units sold | Sum of `Quantity_Sold` |
| Sales | Sales lines | Count all source lines, including repeated products |
| Sales | Average per line | Total sales divided by Sales lines |
| Transactions | Successful amount | Sum of `amount` where trimmed, uppercase `status` equals SUCCESS |
| Transactions | Reported amount | Sum of `amount` across all selected statuses |
| Transactions | Transaction count | Sum of daily row counts by status |
| Transactions | Success rate | Selected SUCCESS count divided by selected transaction count |

For example, two lines of 12.25 produce 24.50 in Total sales and 12.25 in Average per line. One successful transaction among three gives 33.3% when all statuses are visible.

## Where to inspect each step

- [Extraction](../ingestion/bronze.py) writes `data/bronze/<source>/ingestion_date=YYYY-MM-DD/<source>.parquet` by default. The sample tutorial starts at the file step.
- [Bronze](../lakehouse/bronze), [Silver](../lakehouse/silver) and [Gold](../lakehouse/gold) define the transformations. Bronze model names use the prefix `bronze_` in dbt and shorter aliases in DuckDB.
- [Publication SQL](../ingestion/serving.py) copies the four Gold tables together. The Sales view groups lines by sale date, region, category and snapshot. Transactions retains the date and status grain.
- [Power BI definitions](../ingestion/create_powerbi.py) bind the views to the two pages, DAX measures and visuals. Update this guide and the exposures if the reporting views change their inputs.
