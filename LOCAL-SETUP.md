# Run Airflow against PostgreSQL on Windows

[Choose DEV, UAT or PROD and set up local catalog validation](docs/environments.md). Existing commands use DEV by default.

This guide runs the three example models. For the five-task reporting DAG, see [daily reports](docs/airflow.md). For sales and transaction reports, follow the [sample tutorial](docs/first-report.md) or [real data guide](docs/bronze.md).

Windows dbt connects to `localhost:5432`. Airflow runs in Docker Desktop and connects to `host.docker.internal:5432`. Both profiles use the Windows database `postgres` and the same schema. Compose runs Airflow only.

## 1. Prepare Windows

Install Git, PostgreSQL, and Docker Desktop with Linux containers. Start the PostgreSQL service and Docker Desktop. In PowerShell, clone the repository if needed and open the project root.

```powershell
git clone https://github.com/ADITYATRIADI/modern-data-pipeline-dbt-airflow.git
cd modern-data-pipeline-dbt-airflow
docker compose version
```

## 2. Configure local credentials

Use a development role with permission to connect to `postgres` and create objects in a dedicated schema. Create the schema in pgAdmin if needed. Set these entries in the ignored root `.env` file, preserving existing values if already configured.

```dotenv
DBT_MY_USER=your_local_role
DBT_MY_PASSWORD='replace_with_your_password'
DBT_MY_SCHEMA=sandbox
```

Keep credentials out of Git. Compose passes only these three database variables to Airflow. The host and database are fixed in the [container profile](docker/profiles.yml) and [Windows profile](profiles.yml).

**Upgrading from the Docker warehouse** — Airflow will now build in the Windows schema. The old database on port 55432 is separate. This change does not migrate or delete its data. Recreating Airflow clears its container-local history and logs. Save any logs you need first.

## 3. Install dbt on Windows (optional)

With Python 3.12 installed, skip the first command if you already have a virtual environment.

```powershell
py -3.12 -m venv venv
.\venv\Scripts\python.exe -m pip install -r requirements.txt python-dotenv
.\venv\Scripts\python.exe -m dotenv run -- .\venv\Scripts\dbt.exe debug --profiles-dir .
.\venv\Scripts\python.exe -m dotenv run -- .\venv\Scripts\dbt.exe build --profiles-dir .
```

Expect three models and four passing tests. Wait for this build to finish before triggering Airflow.

## 4. Build and verify Airflow

[Airflow login and existing container migration](docs/security.md). Migrate legacy installations before recreating containers.

```powershell
docker compose config --quiet
docker compose up -d --build
docker compose ps
docker compose exec airflow dbt debug --project-dir /opt/airflow/dbt
```

Look for `Connection test: OK`. At startup, dbt generates the manifest used by the [DAG](dags/dbt_project_dag.py). By default, run `docker compose up -d --build` after changing project files. To update the graph on save without rebuilding, follow the [optional auto-sync guide](docs/auto-sync.md).

## 5. Run the example DAG

Open [Airflow](http://localhost:8080), unpause **my_dbt_project_dbt**, and select **Trigger**. In **Graph**, check the logs for all three tasks. The first model removes null IDs. The second reads the first through `ref()` and keeps ID 1. The [third model](models/example/my_third_dbt_model.sql) reads the second and keeps ID 1. The [four tests](models/example/schema.yml) cover the first two models.

```powershell
docker compose exec airflow airflow tasks list my_dbt_project_dbt
```

Expect `dbt_my_first_dbt_model`, `dbt_my_second_dbt_model`, and `dbt_my_third_dbt_model`.

In pgAdmin, connect to the Windows database `postgres` and query your schema. Expect one row with ID 1.

```sql
select * from sandbox.my_third_dbt_model;
```

## 6. Schedule a daily run

The DAG starts in manual mode. For a daily run at 07:00 Jakarta time with Airflow configured for UTC, replace `schedule=None` with `schedule="0 0 * * *"` in the DAG. Run `docker compose up -d --build` and verify the next run in Airflow. Keep the DAG unpaused. The existing `catchup=False` setting skips historical intervals.

## 7. Stop and troubleshoot

Use `docker compose stop` and `docker compose start` to preserve Airflow history. Windows PostgreSQL runs independently.

- For missing variables, check the root `.env` file and any overriding PowerShell environment variables.
- For connection failures, check the Windows PostgreSQL service, port 5432, and access rules for Docker Desktop. Keep access restricted to the development role and trusted clients.
- For missing DAGs, run `docker compose logs airflow` and `docker compose exec airflow airflow dags list-import-errors`.
- An orphan warning for the old PostgreSQL container is expected after upgrading. It can remain stopped without affecting Airflow.

## DuckDB on Windows or Docker

Run in the repository root. PostgreSQL remains the default. The DuckDB target uses the analytics schema in the ignored file `data/warehouse.duckdb`. Use only one writer at a time and close any open database viewer before building.

With an existing Python virtual environment, run these PowerShell commands.

```powershell
New-Item -ItemType Directory -Force data | Out-Null
.\venv\Scripts\python.exe -m pip install -r requirements-duckdb.txt
.\venv\Scripts\dbt.exe build --profiles-dir . --target duckdb --target-path target/duckdb
```

Alternatively, use the standalone Docker service. It mounts the same data directory and does not require PostgreSQL credentials or a running Airflow instance.

```powershell
docker compose -f compose.duckdb.yaml run --rm --build duckdb
```

Expect three tables and four passing tests. Query `select * from analytics.my_third_dbt_model` for one row with ID 1. This setup does not copy data from PostgreSQL or change the scheduled DAG.
