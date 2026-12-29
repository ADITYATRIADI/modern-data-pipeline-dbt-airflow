"""Refresh the dbt graph on disk without rebuilding or publishing any tables."""
import argparse
from datetime import date
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "target/lineage"
GRAPH = ROOT / "docs/generated/lineage.md"
PROFILES = Path(os.environ.get("DBT_PROFILES_DIR", ROOT)).resolve()
FOLDERS = ("models", "lakehouse", "tests", "macros", "analyses", "seeds", "snapshots")


def fingerprint():
    digest = hashlib.sha256()
    files = [ROOT / "dbt_project.yml", PROFILES / "profiles.yml"]
    for folder in FOLDERS:
        files.extend(sorted(p for p in (ROOT / folder).rglob("*")
                            if p.suffix.lower() in {".sql", ".yml", ".yaml", ".py", ".csv"}))
    for file in files:
        digest.update(str(file).encode())
        digest.update(hashlib.sha256(file.read_bytes()).digest())
    return digest.digest()


def diagram(manifest):
    nodes = {**manifest["sources"], **manifest["exposures"]}
    nodes.update({key: node for key, node in manifest["nodes"].items()
                  if node["resource_type"] in {"model", "seed", "snapshot"}})
    parents = manifest["parent_map"]
    selected = {key for key, node in nodes.items()
                if node["original_file_path"].startswith("lakehouse/")
                or node["resource_type"] == "exposure"}
    pending = list(selected)
    while pending:
        for parent in parents[pending.pop()]:
            if parent in nodes and parent not in selected:
                selected.add(parent)
                pending.append(parent)
    if not selected:
        raise ValueError("No lakehouse nodes found")
    ids = {key: f"n{i}" for i, key in enumerate(sorted(selected))}
    lines = ["# dbt data lineage", "", "Generated from the DuckDB manifest. "
             "Arrows point from an input to its consumer. "
             "[Trace Power BI measures and external steps](../lineage.md).", "",
             "```mermaid", "flowchart TD"]
    for key, uid in ids.items():
        node = nodes[key]
        label = node["name"]
        if node["resource_type"] == "source":
            label = node["source_name"] + "." + label
        elif node["resource_type"] == "exposure":
            label = "Exposure - " + label
        label = "".join(c if c.isalnum() or c in " ._-" else "_" for c in label)
        lines.append(f'    {uid}["{label}"]')
    for key, uid in ids.items():
        for parent in sorted(parents[key]):
            if parent in ids:
                lines.append(f"    {ids[parent]} --> {uid}")
    return "\n".join(lines + ["```", ""])


def replace(path, content):
    if path.exists() and path.read_bytes() == content:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=path.parent) as staging:
        temp = Path(staging) / path.name
        temp.write_bytes(content)
        os.replace(temp, path)


def generate():
    dbt = shutil.which("dbt", path=str(Path(sys.executable).parent)) or shutil.which("dbt")
    if not dbt:
        raise RuntimeError("Install requirements-duckdb.txt first")
    with TemporaryDirectory() as tmp:
        args = ["--profiles-dir", str(PROFILES), "--target", "duckdb",
                "--target-path", tmp, "--vars", f"snapshot_date: {date.today()}"]
        subprocess.run([dbt, "parse", "--no-partial-parse", *args], cwd=ROOT, check=True)
        subprocess.run([dbt, "docs", "generate", "--static", "--empty-catalog",
                        "--no-compile", *args], cwd=ROOT, check=True)
        manifest = json.loads((Path(tmp) / "manifest.json").read_bytes())
        graph = diagram(manifest).encode()
        html = (Path(tmp) / "static_index.html").read_bytes()
        if not html:
            raise ValueError("Empty dbt Docs output")
        replace(OUTPUT / "static_index.html", html)
        replace(GRAPH, graph)
        print("Updated dbt Docs and the lineage diagram.", flush=True)


def watch():
    previous = None
    while True:
        try:
            current = fingerprint()
            if current != previous:
                time.sleep(1)
                if fingerprint() != current:
                    continue
                generate()
                previous = current
            time.sleep(3)
        except (OSError, ValueError, subprocess.CalledProcessError, RuntimeError) as error:
            print(f"Lineage refresh failed. Retrying in 15 seconds. {error}", flush=True)
            time.sleep(15)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--watch", action="store_true")
    if parser.parse_args().watch:
        watch()
    else:
        generate()
