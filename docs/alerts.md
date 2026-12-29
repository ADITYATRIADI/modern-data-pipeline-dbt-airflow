# Daily pipeline alerts

The `alerts` service checks PostgreSQL and the Airflow failure queue every 60 seconds. It runs independently of the scheduler. Keep Docker Desktop running. If the computer or monitor is offline, it cannot send a warning until it starts again.

## Start with local logs

From the repository root, use the same Compose project and environment file as Airflow. Omit `--env-file` if you use the checkout's own `.env`.

```powershell
docker compose --env-file "./.env" -p pipeline-lab-dev up -d alerts
Get-Content .\data\alerts\alerts.log -Tail 20
docker compose --env-file "./.env" -p pipeline-lab-dev logs --tail 20 alerts
```

The log appears on the first event. Check `data/alerts/state.json` for current publication issues. An empty object means there are no active publication warnings. The service never starts the DAG or updates reporting tables.

| Event | When it fires | What to inspect |
| --- | --- | --- |
| Task failed | A task in daily_duckdb_reports fails after retries | Open the task log in Airflow. For bronze, silver or gold, check the dbt model and test results. For reconcile, compare the source groups to Gold. |
| Missing publication | No history is available yet | Check that the [DAG](airflow.md) is enabled and publish_gold has succeeded at least once. |
| Late or future snapshot | Before 09:00 Jakarta, yesterday is acceptable. From 09:00 the snapshot must be dated today. | Review the [latest publication](dashboard.md#check-the-latest-publication). |
| Volume change | Sales or transaction fact counts rise or fall by at least 30% vs. the most recent earlier snapshot date | Check the export. Same-day retries do not replace the baseline. No baseline skips this check. A change from zero to a positive count triggers a warning. |
| Database unavailable | The read-only query fails | Check PostgreSQL availability and SELECT access to reporting.publication_history. |

Task failures are individual events. Manual state changes, an offline scheduler and DAG import errors may not trigger a task callback. The independent deadline check can still detect a missed publication. The monitor compares the latest committed snapshot each minute. It does not inspect Power BI browser activity.

## Enable email

Add these settings to your private environment file. Use an account that supports authenticated SMTP with STARTTLS. Use a dedicated application password if your provider requires one. Keep passwords out of Git, screenshots and chat.

```dotenv
ALERT_CHANGE_PERCENT=30
ALERT_DEADLINE_WIB=9
ALERT_EMAIL_ENABLED=true
ALERT_TO=your-address@example.com
SMTP_HOST=smtp.example.com
SMTP_PORT=587
SMTP_USER=sender@example.com
SMTP_PASSWORD=replace-locally
SMTP_FROM=sender@example.com
```

Replace all examples with your own settings. Choose one recipient. The deadline accepts whole hours from 0 through 23. The percentage must be a positive integer. This client requires STARTTLS and password authentication. Implicit TLS on port 465 and OAuth-only accounts need a different client.

Run the same Compose startup command again to load changes. Enabling email sends any current publication warning on the first check. Past local-only task events stay local. To switch back to local logs, set `ALERT_EMAIL_ENABLED=false` and repeat the startup command.

Unchanged warnings are suppressed across restarts. Changes and recoveries generate new messages. Failed email deliveries stay in `data/alerts/pending` and retry every minute in order. Disabling email pauses that queue. Review pending messages before enabling it again. Local event archives and logs under `data/alerts` are ignored by Git and retained until removed.

## Test without sending mail

```powershell
.\venv\Scripts\python.exe -m unittest ingestion.test_alerts
```

Tests simulate SMTP, database outages, retries, recovery and threshold changes. A passing test does not verify provider credentials or inbox delivery.
