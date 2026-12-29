"""One-time migration of local standalone Airflow state before enabling login."""
import argparse
from datetime import datetime
from pathlib import Path
import subprocess
import sys

from ingestion.environment import ROOT, settings


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("environment", choices=("dev", "uat", "prod"))
    parser.add_argument("--env-file", type=Path, required=True)
    args = parser.parse_args()
    name = args.environment
    file = args.env_file.resolve()
    env = settings(name, file)
    project = "pipeline-lab-dev" if name == "dev" else f"pipeline-lab-{name}"
    compose = ["docker", "compose", "--env-file", str(file), "-p", project]

    def run(*cmd, **kwargs):
        return subprocess.run(cmd, cwd=ROOT, env=env, check=True, **kwargs)

    def output(*cmd):
        return run(*cmd, capture_output=True, text=True).stdout.strip()

    container = output(*compose, "ps", "-q", "airflow")
    if not container or len(container.splitlines()) != 1:
        sys.exit("Expected one running legacy Airflow container")
    mounts = output("docker", "inspect", "--format", "{{range .Mounts}}{{println .Destination}}{{end}}", container)
    if "/opt/airflow/state" in mounts:
        sys.exit("Already using the persistent state volume")
    run(*compose, "config", "--quiet")
    run("docker", "exec", container, "python", "-c", """
import sqlite3
db = sqlite3.connect("file:/opt/airflow/airflow.db?mode=ro", uri=True)
if db.execute("select count(*) from dag_run where state in ('running','queued')").fetchone()[0]:
    raise SystemExit("Wait for active DAG runs before migrating")
print("Prior DAG runs:", db.execute("select count(*) from dag_run").fetchone()[0])
""")
    archive = ROOT / "runtime" / name / "airflow-migration" / datetime.now().strftime("%Y%m%d-%H%M%S")
    archive.mkdir(parents=True)
    print(f"Saving private state to {archive}", flush=True)
    run("docker", "stop", "-t", "60", container)
    helper = [*compose, "run", "--no-deps", "--rm", "-T", "--entrypoint", "bash", "airflow", "-ec"]
    try:
        run(*compose, "run", "--no-deps", "--rm", "-T", "--user", "0:0", "--entrypoint", "chown",
            "airflow", "50000:0", "/opt/airflow/state")
        for item in ("airflow.db", "logs"):
            with (archive / (item + ".tar")).open("xb") as stream:
                run("docker", "cp", f"{container}:/opt/airflow/{item}", "-", stdout=stream)
        for item in ("airflow.db", "logs"):
            with (archive / (item + ".tar")).open("rb") as stream:
                run(*helper, f"cd /opt/airflow/state && test ! -e {item} && tar --no-same-owner -xf -",
                    stdin=stream)
        run(*helper, """cd /opt/airflow/state && test -d logs && python - <<'PY'
import sqlite3
db = sqlite3.connect("file:airflow.db?mode=ro", uri=True)
if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
    raise SystemExit("Invalid metadata copy")
print("Copied DAG runs:", db.execute("select count(*) from dag_run").fetchone()[0])
PY""")
    except BaseException:
        run("docker", "start", container)
        raise
    run(*compose, "up", "-d", "--no-deps", "--no-build", "airflow")


if __name__ == "__main__":
    main()
