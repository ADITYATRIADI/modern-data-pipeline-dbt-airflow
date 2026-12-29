# Refresh Airflow tasks when you save a dbt model

The default [Compose file](../compose.yaml) copies project files into the image. The optional setup below mounts your source files read-only and refreshes the dbt manifest on save. It updates the graph without running the pipeline or writing to PostgreSQL.

## 1. Choose the model folder

Run Compose commands from the directory containing `compose.yaml` and the [local credentials](../LOCAL-SETUP.md). If you already have the watcher running, skip to step 3.

For a single checkout, leave `DBT_MODELS_DIR` unset. Docker will read `./models`. If VS Code edits a different checkout, add the absolute path of its **models** directory to the Compose project's ignored `.env` file. For example, replace the username in this path.

```dotenv
DBT_MODELS_DIR=C:/Users/your-name/GitHub/modern-data-pipeline-dbt-airflow/models
```

Only the model directory changes. Macros, profiles, DAGs, and project settings still come from the Compose checkout. The Windows dbt CLI uses the project you run it from.

## 2. Enable the watcher once

Create `docker/watch_dbt.py` in the Compose checkout with the following contents.

<details>
<summary>Show the Python watcher</summary>

```python
"""Refresh Airflow's dbt manifest on saved project changes, including on Docker Desktop."""
import os
from pathlib import Path
import subprocess
import time


def snapshot():
    files = [Path("dbt_project.yml"), Path("docker/profiles.yml")]
    for folder in ("models", "macros", "tests", "seeds", "snapshots", "analyses"):
        files.extend(p for p in Path(folder).rglob("*")
                     if p.suffix.lower() in {".sql", ".py", ".yaml", ".yml", ".csv", ".md"})
    state = {}
    for path in files:
        info = path.stat()
        state[path] = (info.st_mtime_ns, info.st_size)
    return state


def main():
    airflow = None
    previous = None
    target = Path("target")
    staging = target / "watch"
    while airflow is None or airflow.poll() is None:
        try:
            current = snapshot()
            if current != previous:
                time.sleep(1)
                if current != snapshot():
                    continue
                print("[dbt-watch] Parsing project")
                result = subprocess.run(["dbt", "parse", "--target-path", str(staging)])
                if result.returncode == 0:
                    os.replace(staging / "manifest.json", target / "manifest.json")
                    print("[dbt-watch] Manifest updated")
                    if airflow is None:
                        airflow = subprocess.Popen(["airflow", "standalone"])
                else:
                    print("[dbt-watch] Parse failed. Fix the files and save again.")
                previous = current
        except OSError as error:
            print(f"[dbt-watch] Retrying after filesystem error: {error}")
        time.sleep(3)
    return airflow.returncode


if __name__ == "__main__":
    raise SystemExit(main())
```

</details>

Create `compose.override.yaml` beside `compose.yaml`. If an override already exists, merge these settings into its Airflow service. The base file supplies the credentials, build settings, and UI port.

```yaml
services:
  airflow:
    environment:
      AIRFLOW__DAG_PROCESSOR__MIN_FILE_PROCESS_INTERVAL: "5"
      AIRFLOW__CORE__MIN_SERIALIZED_DAG_UPDATE_INTERVAL: "5"
    volumes:
      - ${DBT_MODELS_DIR:-./models}:/opt/airflow/dbt/models:ro
      - ./macros:/opt/airflow/dbt/macros:ro
      - ./tests:/opt/airflow/dbt/tests:ro
      - ./snapshots:/opt/airflow/dbt/snapshots:ro
      - ./seeds:/opt/airflow/dbt/seeds:ro
      - ./analyses:/opt/airflow/dbt/analyses:ro
      - ./dbt_project.yml:/opt/airflow/dbt/dbt_project.yml:ro
      - ./docker:/opt/airflow/dbt/docker:ro
      - ./dags:/opt/airflow/dags:ro
    command: ["bash", "-c", "cd /opt/airflow/dbt && exec python -u docker/watch_dbt.py"]
```

Save any Airflow logs you need before recreating the container. Its local history may be lost. From PowerShell, run the following commands once and repeat them if you change the mount path.

```powershell
docker compose config --quiet
docker compose up -d --build airflow
```

## 3. Check the latest graph

Save the SQL file in the selected folder. The watcher checks files every few seconds, runs `dbt parse`, and replaces the manifest only after parsing succeeds. Allow about 15–30 seconds, then open the latest version of **my_dbt_project_dbt** in [Airflow](http://localhost:8080). An older run can still show the previous graph.

```powershell
docker compose exec airflow ls /opt/airflow/dbt/models/example
docker compose logs --tail 200 airflow | Select-String 'dbt-watch|Compilation Error'
docker compose exec airflow airflow tasks list my_dbt_project_dbt
```

| Observation | Next step |
| --- | --- |
| The container cannot see `my_third_dbt_model.sql` | Compare the full file path in VS Code with the selected models folder. Correct `DBT_MODELS_DIR` and recreate Airflow. |
| The log says `Parse failed` | Inspect `docker compose logs airflow`, fix the reported file, and save again. The last valid manifest stays in place. |
| The manifest updated but the task is missing | Check that the model is enabled and not ephemeral. Inspect `docker compose exec airflow airflow dags list-import-errors`. |
| The CLI lists all three tasks | Refresh the latest DAG graph. Trigger a new run to build the tables. |

The expected chain is **dbt_my_first_dbt_model → dbt_my_second_dbt_model → dbt_my_third_dbt_model**. Editing a query without changing its name or dependencies keeps the same task graph.
