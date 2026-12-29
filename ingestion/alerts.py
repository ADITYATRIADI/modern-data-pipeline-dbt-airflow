"""Monitor published snapshots independently of the Airflow scheduler."""
from ingestion.environment import DATABASE
from contextlib import closing
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
import json
import os
from pathlib import Path
import smtplib
import ssl
import time

import psycopg2

ROOT = Path("/opt/airflow/data/alerts")
WIB = timezone(timedelta(hours=7))


def evaluate(rows, now, threshold, deadline):
    if not rows:
        return {"missing": "No publication recorded. Check the DAG schedule and publish_gold."}
    current = rows[0]
    day = current[0]
    expected = now.date() - timedelta(days=int(now.hour < deadline))
    issues = {}
    if day < expected:
        issues["late"] = f"Latest snapshot {day} is older than expected. Check daily_duckdb_reports."
    elif day > now.date():
        issues["future"] = f"Snapshot {day} is ahead of the Jakarta date."
    if len(rows) > 1:
        for index, field in enumerate(("sales", "transactions"), 1):
            old, new = rows[1][index], current[index]
            if new != old and abs(new - old) * 100 >= threshold * old:
                issues[field] = f"{field} rows changed from {old} to {new} on {day}."
    return issues


def snapshots():
    with closing(psycopg2.connect(
        host="host.docker.internal", dbname=DATABASE, port=5432,
        user=os.environ["DBT_MY_USER"], password=os.environ["DBT_MY_PASSWORD"],
        connect_timeout=5, options="-c statement_timeout=10000 -c default_transaction_read_only=on"
    )) as pg, pg.cursor() as cur:
        cur.execute("SELECT to_regclass('reporting.publication_history')")
        if cur.fetchone()[0] is None:
            return []
        cur.execute("""
            WITH latest AS (
                SELECT snapshot_date, sales_rows, transaction_rows
                FROM reporting.publication_history ORDER BY publication_id DESC LIMIT 1
            )
            SELECT * FROM latest
            UNION ALL
            (SELECT snapshot_date, sales_rows, transaction_rows
             FROM reporting.publication_history
             WHERE snapshot_date < (SELECT snapshot_date FROM latest)
             ORDER BY snapshot_date DESC, publication_id DESC LIMIT 1)
            ORDER BY snapshot_date DESC
        """)
        return cur.fetchall()


def send_email(message, env):
    mail = EmailMessage()
    mail["From"] = env["SMTP_FROM"]
    mail["To"] = env["ALERT_TO"]
    mail["Subject"] = "[dbt] Daily reporting alert"
    mail.set_content(message)
    context = ssl.create_default_context()
    with smtplib.SMTP(env["SMTP_HOST"], int(env.get("SMTP_PORT", "587")), timeout=15) as smtp:
        smtp.starttls(context=context)
        smtp.login(env["SMTP_USER"], env["SMTP_PASSWORD"])
        smtp.send_message(mail)


def save(path, data):
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(data), encoding="utf-8")
    temp.replace(path)


def cycle(root, now, env):
    for directory in ("incoming", "processed", "pending"):
        (root / directory).mkdir(parents=True, exist_ok=True)
    state = root / "state.json"
    previous = json.loads(state.read_text()) if state.exists() else {}
    enabled = env.get("ALERT_EMAIL_ENABLED", "").lower() == "true"
    first_email = enabled and not (root / "email-enabled").exists()
    events = []
    for file in sorted((root / "incoming").glob("*.json")):
        item = json.loads(file.read_text())
        events.append(f"{item.get('dag', 'daily_duckdb_reports')} failed at {item['task']} in run {item['run']}. Check Airflow logs.")
        file.replace(root / "processed" / file.name)
    try:
        issues = evaluate(snapshots(), now, int(env["ALERT_CHANGE_PERCENT"]), int(env["ALERT_DEADLINE_WIB"]))
    except psycopg2.Error:
        issues = {**previous, "database": "Cannot read PostgreSQL publication history. Check connectivity and permissions."}
    for key, message in issues.items():
        if first_email or previous.get(key) != message:
            events.append(message)
    for key in previous.keys() - issues.keys():
        events.append(f"Cleared alert: {key}.")
    if events:
        message = now.isoformat(timespec="seconds") + "\n" + "\n".join(events)
        print(message, flush=True)
        with (root / "alerts.log").open("a", encoding="utf-8") as log:
            log.write(message + "\n")
        if enabled:
            save(root / "pending" / (now.strftime("%Y%m%d%H%M%S%f") + ".json"), message)
    if issues != previous or not state.exists():
        save(state, issues)
    if first_email:
        (root / "email-enabled").touch()
    elif not enabled:
        (root / "email-enabled").unlink(missing_ok=True)
    if enabled:
        for file in sorted((root / "pending").glob("*.json")):
            try:
                send_email(json.loads(file.read_text()), env)
            except (OSError, ValueError, KeyError, smtplib.SMTPException):
                print("Email delivery failed. Check SMTP settings. Will retry next cycle.", flush=True)
                break
            file.unlink()


if __name__ == "__main__":
    if not 0 <= int(os.environ["ALERT_DEADLINE_WIB"]) <= 23 or int(os.environ["ALERT_CHANGE_PERCENT"]) <= 0:
        raise SystemExit("Expected a deadline hour from 0 to 23 and a positive change percentage.")
    print("Monitoring publication history and Airflow failures every 60 seconds.", flush=True)
    while True:
        cycle(ROOT, datetime.now(WIB), os.environ)
        time.sleep(60)
