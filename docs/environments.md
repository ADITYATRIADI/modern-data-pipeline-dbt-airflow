# Local environments and hosted CI

[Backup and disaster recovery](backup.md) covers the 02:00 Jakarta backup, 14-day retention and isolated restore by date.

Use DEV for the existing warehouse. UAT and PROD are isolated local rehearsals on the same Windows machine, PostgreSQL server and source checkout. They share code and the Docker host. They do not provide separate production infrastructure or a security boundary against the machine administrator.

| Environment | PostgreSQL database | Data directory | Compose project | Airflow port |
| --- | --- | --- | --- | --- |
| dev | postgres | data | pipeline-lab-dev | 8080 |
| uat | dbt_uat | runtime/uat/data | pipeline-lab-uat | 8081 |
| prod | dbt_prod | runtime/prod/data | pipeline-lab-prod | 8082 |

```mermaid
flowchart TD
    A[Push or PR] --> B[GitHub-hosted CI]
    B --> C[Temporary PostgreSQL and synthetic DuckDB]
    D[Local PowerShell] --> E[Catalog validator]
    E --> F[Compare DEV catalog with read-only metadata]
    G[Local launcher] --> H[DEV]
    G --> I[UAT]
    G --> J[PROD rehearsal]
```

## 1. Provision only on a new machine

Skip this section if the two local databases and their credentials already exist. Start in the repository root after [installing dependencies](first-report.md). Provisioning requires a local PostgreSQL administrator with permission to create roles and databases. Create a separate private file named `pipeline-admin.env` under your Windows home directory. Use the keys DBT_MY_USER and DBT_MY_PASSWORD for the local administrator and DBT_MY_SCHEMA for the source schema (pipeline_demo in the tutorial). Keep this file outside the repository. Do not use administrator credentials for the running pipeline. Provisioning reads the two source column layouts from DEV, including types and nullability. It creates empty source tables under warehouse_source without copying records, indexes, triggers or defaults. It also creates an empty DuckDB warehouse per environment.

```powershell
$admin = "$HOME/pipeline-admin.env"
.\venv\Scripts\python.exe -m ingestion.provision --admin-file $admin uat
.\venv\Scripts\python.exe -m ingestion.provision --admin-file $admin prod
```

Each login owns its matching database. PUBLIC receives no database access there. Generated passwords are in the ignored repository files `.env.uat` and `.env.prod`. Restrict access to these files and keep them out of logs and Git. Email is disabled by default. Provisioning refuses existing files, roles or databases. Database creation cannot be rolled back as a unit. Inspect partial resources after an interruption before retrying.

## 2. Choose the environment for each command

[Airflow login and existing container migration](security.md). Migrate legacy installations before recreating containers.

Use the launcher for UAT and PROD. Passing a credential file alone does not select an environment. The launcher sets the database, file paths, port and Compose project for a single child process. Existing DEV commands remain available. Set the DEV file path to match your machine.

```powershell
$dev = "./.env"
.\venv\Scripts\python.exe -m ingestion.environment dev --env-file $dev validate_catalog
.\venv\Scripts\python.exe -m ingestion.environment uat dbt parse --target duckdb
.\venv\Scripts\python.exe -m ingestion.environment uat catalog
.\venv\Scripts\python.exe -m ingestion.environment uat validate_catalog
.\venv\Scripts\python.exe -m ingestion.environment prod compose config --services
```

The dbt profile's PostgreSQL target keeps its legacy name dev on Windows. The selected database comes from the launcher. Use the printed database name to confirm routing. DuckDB, exports, recovery copies, alert queues, catalogs and Power BI projects use the selected data directory. Rebuild the image once for new Compose projects. Start only the environment you need.

```powershell
.\venv\Scripts\python.exe -m ingestion.environment uat compose up -d --build
.\venv\Scripts\python.exe -m ingestion.environment uat compose ps
.\venv\Scripts\python.exe -m ingestion.environment uat compose stop
```

Airflow is bound to localhost and uses development authentication. Keep the daily DAG paused until both source tables contain authorized data. An empty fact table blocks publication. An empty environment can pass catalog validation because that test checks metadata agreement, not data readiness. A Power BI project generated with `uat create_powerbi` or `prod create_powerbi` needs its corresponding reporting views before visuals can load.

## 3. Validate a real catalog without changing data

The [validator](../ingestion/validate_catalog.py) opens DuckDB read-only, requests read-only PostgreSQL transactions, checks the selected database, then compares visible metadata and definitions with the existing local HTML. It does not create test objects or rewrite the catalog. Exit code 0 means the metadata matches. If it fails, check credentials, visibility, file locks and the [watcher](catalog.md) before retrying.

## 4. Run tests safely

[Hosted CI](../.github/workflows/dbt-cicd.yml) uses temporary PostgreSQL and synthetic snapshots. Run local catalog checks directly on your own workstation. No runner registration or GitHub secrets are needed.
