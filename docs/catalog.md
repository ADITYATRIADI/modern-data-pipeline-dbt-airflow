# Data catalog and column dictionary

Open the generated HTML file in a browser. It works offline and includes a search box, schema filter and a list of tables and views grouped by database.

```powershell
Invoke-Item .\data\catalog\index.html
```

Try searching for **successful_amount** and selecting **gold**. Open the transaction fact to see how successful payments are represented. Search for **ingestion_date** to compare the snapshot date in DuckDB with the last change date in PostgreSQL reporting tables.

## Watch for schema changes

The Compose service `catalog` checks the live DuckDB and PostgreSQL metadata, model descriptions, glossary, SQL references and HTML template every 60 seconds. It works while the reporting DAG is paused. It needs Docker Desktop, an existing warehouse file and a reachable PostgreSQL server. Start only this service from the repository root.

```powershell
docker compose --env-file "./.env" -p pipeline-lab-dev up -d --no-deps catalog
docker compose --env-file "./.env" -p pipeline-lab-dev logs --tail 10 -f catalog
```

Use Ctrl+C to leave the logs. To pause the watcher, use the same Compose prefix with `stop catalog`. If your checkout contains its own private environment file, omit the environment argument. Reapply the startup command after changing connection credentials.

Without Docker, run the following in a dedicated terminal instead. Stop with Ctrl+C.

```powershell
.\venv\Scripts\python.exe -m ingestion.catalog --watch --env-file "./.env"
```

- The watcher opens the warehouse read-only and closes connections between checks. Only the generated catalog directory is writable through the data mount.
- It replaces the HTML only if the displayed content changes or the file is missing. The timestamp indicates the last content change. **Catalog unchanged** means the check succeeded. Row changes alone do not regenerate it.
- A database lock, connection error or invalid YAML leaves the last successful file available. The watcher retries after 60 seconds. Close any DBeaver connection holding an exclusive lock.
- Refresh the open browser tab to see the new file. A change to a SQL model only alters the displayed database columns once that model has been built. Reviewed descriptions can change independently.
- The catalog covers the schemas listed below. It does not start Airflow, run dbt or publish data.

## Generate or refresh

The daily publisher refreshes the file after a successful PostgreSQL commit. Reload the browser after publication. If generation fails, the prior file stays available and the task log records a warning. Check the generation time in the header. An isolated backfill does not refresh the live catalog.

For a first run or after editing descriptions, close any DBeaver connection locking DuckDB. From the repository root, run the following commands. Omit the environment argument if the repository has its own private environment file.

```powershell
.\venv\Scripts\python.exe -m ingestion.catalog --env-file "./.env"
Invoke-Item .\data\catalog\index.html
```

With the existing Airflow container running you can also use the mounted code.

```powershell
docker exec -w /opt/airflow/dbt pipeline-lab-dev-airflow-1 /home/airflow/dbt-env/bin/python -m ingestion.catalog
```

## What the catalog describes

| Field | Source |
| --- | --- |
| Names, types and table or view classification | Visible metadata in DuckDB and PostgreSQL information_schema |
| DuckDB layers | Bronze, Silver and Gold in the current warehouse |
| PostgreSQL objects | sales_data and transactions in DBT_MY_SCHEMA, plus visible objects in reporting |
| Business descriptions | [dbt model and column definitions](../lakehouse/schema.yml), [shared glossary](../ingestion/dictionary.yml) and reporting-specific definitions |
| Column checks | Direct column tests declared in lakehouse/schema.yml. A dash means no column test is listed here. See [fact checks](data-quality.md) for cross-table rules. |
| Sources | Dated Parquet names, simple model refs and maintained PostgreSQL mappings. Use [lineage](lineage.md) for the full dependency graph. |

Database structure is discovered automatically. Business meaning requires review. Add shared definitions to the glossary using lowercase names with spaces replaced by underscores. A model-specific column description takes priority. Unknown definitions are marked **Needs description**. Update the reporting mappings in [catalog.py](../ingestion/catalog.py) when a view's inputs change.

The generator reads metadata without sampling business records. The local file still reveals schema names and business definitions, so keep it in the ignored data directory. A missing object can mean the connection lacks visibility or the corresponding pipeline phase has not run yet.
