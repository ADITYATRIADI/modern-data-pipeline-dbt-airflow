# Run the sales pipeline on Windows

Start here for a complete DEV installation on a **fresh local PostgreSQL instance**. To learn dbt without any accounts, use the separate [five-row DuckDB exercise](first-report.md) instead. Use separate folders for the two exercises.

```mermaid
flowchart LR
    A["PostgreSQL: pipeline_demo"] --> B["Daily Parquet files"]
    B --> C["DuckDB Bronze: raw rows"]
    C --> D["Silver: clean dates and status"]
    D --> E["Gold: facts and daily totals"]
    E --> F{"Checks pass?"}
    F -->|Yes| G["PostgreSQL: reporting"]
    G --> H["Power BI DirectQuery"]
    F -->|No| I["Keep last published report"]
```

Airflow runs these steps in order. The source and the published reports use different schemas in the same local database. A source change appears in Power BI after the next successful publication and a visual refresh.

## 1. Install and clone

Install Git, Python 3.12 with the Windows launcher, PostgreSQL 16 with pgAdmin, and Docker Desktop using Linux containers. Start PostgreSQL and Docker Desktop. Power BI Desktop is optional. Run the following blocks in one PowerShell window. If using a fork, replace the clone URL with your fork.

```powershell
Set-Location $HOME
git clone https://github.com/ADITYATRIADI/modern-data-pipeline-dbt-airflow.git pipeline-lab
Set-Location .\pipeline-lab
Test-Path .\compose.yaml
py -3.12 -m venv venv
$python = ".\venv\Scripts\python.exe"
& $python -m pip install -r requirements-duckdb.txt
.\venv\Scripts\dbt.exe --version
docker compose version
```

Expect `True` and both dbt adapters. Python 3.13 also works. The DuckDB requirements include the PostgreSQL requirements. Always run commands beside `compose.yaml`, including after reopening PowerShell.

## 2. Create a dedicated tutorial login

Use a disposable local server on port 5432. The project uses the database named `postgres` in DEV. Do not point this lab at a server with existing reports or other workloads.

1. In pgAdmin, connect as the local administrator. Under **Login/Group Roles**, create `pipeline_demo_user`. Set a unique password on **Definition**. Under **Privileges**, enable login only. A long random password using letters, numbers, hyphens and underscores avoids shell and dotenv interpolation.
2. In the **postgres** database, open Query Tool as the administrator. Run the following grant for this tutorial database only.

```sql
GRANT CONNECT, CREATE ON DATABASE postgres TO pipeline_demo_user;
```

3. Register another pgAdmin connection to `localhost:5432`, database `postgres`, as **pipeline_demo_user**. Confirm the login with `SELECT current_user, current_database();`.
4. Open [demo-source.sql](demo-source.sql) in that connection and execute the entire file once. Expect two sales lines totaling **24.50** and three transactions. If either schema exists, stop and use a fresh server. The script creates both schemas in one transaction.

## 3. Put each credential in the right place

```powershell
if (!(Test-Path .\.env)) { Copy-Item .\.env.example .\.env }
notepad .\.env
```

Fill in the blank `DBT_MY_PASSWORD=` with the password created in step 2. Save as **.env**, not .env.txt. Keep the existing username and schema for this example.

| Connection | Where to configure it | What to enter |
| --- | --- | --- |
| DEV source and publication | `.env` beside `compose.yaml` | `DBT_MY_USER=pipeline_demo_user`, your `DBT_MY_PASSWORD`, `DBT_MY_SCHEMA=pipeline_demo` |
| DuckDB | Automatic | Local file `data/warehouse.duckdb`. No separate password. |
| Airflow UI | `.airflow-auth/passwords.json` after first startup | Use `operator` for triggers or `reader` to view. Separate credentials from PostgreSQL. |
| Power BI | Power BI Desktop > Database authentication | PostgreSQL credentials for the reporting views, preferably a separate read-only role |
| Email alerts | Optional SMTP fields in `.env` | Leave disabled for this exercise. Follow [email setup](alerts.md#enable-email) later. |
| UAT and PROD | Separate `.env.uat` and `.env.prod` in the project root | Optional [environment setup](environments.md). Use dedicated accounts for each. |

You do not need Neon, GitHub Actions secrets or a self-hosted runner. Profiles already read environment variables. Never put passwords in SQL, YAML, the example file, screenshots, chat or Git. The files are plaintext. Restrict access to your Windows account.

```powershell
git check-ignore .env
& $python -m ingestion.environment dev compose config --quiet
& $python -m ingestion.environment dev dbt debug --target dev
```

Expect `.env` and a successful database connection. The launcher loads the project root file. Avoid printing the full Compose configuration because it includes credentials.

## 4. Run the pipeline

This is a first installation. For existing Airflow containers, [migrate metadata first](security.md#upgrade-a-running-legacy-installation). Avoid running another checkout using the same Compose project or port.

```powershell
& $python -m ingestion.environment dev compose up -d --build airflow
& $python -m ingestion.environment dev compose ps
& $python -m ingestion.environment dev compose exec airflow airflow dags list
```

Wait for startup and open [Airflow DEV](http://localhost:8080). Follow [login instructions](security.md) and use **operator**. Use a separate browser profile for each environment. Docker connects to Windows PostgreSQL through `host.docker.internal`. If the host test passed but the container cannot connect, check Docker Desktop connectivity and PostgreSQL access for this role and database. Keep access restricted.

For a single run, leave **daily_duckdb_reports** paused and run the command below. Close any DuckDB connection in DBeaver first. The example DAG `my_dbt_project_dbt` does not publish these reports.

```powershell
& $python -m ingestion.environment dev compose exec airflow airflow dags test daily_duckdb_reports
& $python -m ingestion.environment dev serving --status
```

## 5. Verify the publication

In pgAdmin, use the tutorial login to run these queries.

```sql
SELECT count(*) AS sales_lines, sum(sales_amount) AS sales FROM reporting.fct_sales;
SELECT count(*) AS transactions, sum(successful_amount) AS successful FROM reporting.fct_transactions;
```

Expect **2 and 24.50**, then **3 and 10**. Only one transaction succeeded. The ingestion date is today's Jakarta date even though the sample business date is January 1, 2026.

## 6. Explore and develop

- [Open Power BI](dashboard.md#open-the-report) to generate the report and connect to the published views.
- Follow [lineage](lineage.md) and edit transformations in `lakehouse/`. Add tests in `tests/`, repeat step 4's single run, then compare the results in step 5.
- To automate, unpause **daily_duckdb_reports** for 07:00 Jakarta time. [Backup](backup.md) runs independently at 02:00 while Docker is running. The optional catalog, alerts and lineage watchers are separate services.
- To stop the lab, run `& $python -m ingestion.environment dev compose stop airflow`. Start it again with `compose start airflow` using the same launcher. After editing credentials, repeat the Compose **up** command to reload them. Avoid deleting volumes.

For errors, check [Airflow tasks](airflow.md), [expected input columns](bronze.md#check-your-source-columns) and [reconciliation](data-quality.md). For publication of a fork, review the [public release checklist](public-release.md).
