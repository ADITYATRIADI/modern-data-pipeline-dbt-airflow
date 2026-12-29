import json
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from ingestion import alerts


class AlertsTest(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 5, 10, 9, tzinfo=alerts.WIB)
        self.today = self.now.date()
        self.yesterday = self.today - timedelta(days=1)
        self.env = dict(ALERT_DEADLINE_WIB="9", ALERT_CHANGE_PERCENT="30",
                        ALERT_EMAIL_ENABLED="true", ALERT_TO="ops@example.test",
                        SMTP_HOST="smtp.example.test", SMTP_FROM="dbt@example.test",
                        SMTP_USER="dbt", SMTP_PASSWORD="example-only")

    def test_deadline_and_volume(self):
        yesterday = (self.yesterday, 100, 10)
        self.assertEqual(alerts.evaluate([yesterday], self.now.replace(hour=8), 30, 9), {})
        self.assertIn("late", alerts.evaluate([yesterday], self.now, 30, 9))
        issues = alerts.evaluate([(self.today, 130, 0), yesterday], self.now, 30, 9)
        self.assertEqual(set(issues), {"sales", "transactions"})
        self.assertEqual(alerts.evaluate([(self.today, 71, 12), yesterday], self.now, 30, 9), {})

    @patch("ingestion.alerts.smtplib.SMTP")
    @patch("ingestion.alerts.snapshots")
    def test_retry_deduplication_and_recovery(self, snapshots, smtp):
        snapshots.return_value = []
        client = smtp.return_value.__enter__.return_value
        client.send_message.side_effect = [OSError(), None, None]
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for _ in range(3):
                alerts.cycle(root, self.now, self.env)
            self.assertEqual(client.send_message.call_count, 2)
            client.starttls.assert_called()
            self.assertFalse(list((root / "pending").iterdir()))
            snapshots.return_value = [(self.today, 1, 2)]
            alerts.cycle(root, self.now, self.env)
            self.assertIn("Cleared alert: missing", client.send_message.call_args.args[0].get_content())

    @patch("ingestion.alerts.send_email")
    @patch("ingestion.alerts.snapshots", side_effect=alerts.psycopg2.OperationalError())
    def test_local_task_failure_during_database_outage(self, snapshots, send):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "incoming").mkdir()
            (root / "incoming/test.json").write_text(json.dumps({"dag": "backfill_duckdb_reports", "task": "rebuild_snapshots", "run": "test"}))
            for _ in range(2):
                alerts.cycle(root, self.now, {**self.env, "ALERT_EMAIL_ENABLED": "false"})
            log = (root / "alerts.log").read_text()
            self.assertEqual(log.count("backfill_duckdb_reports failed at rebuild_snapshots"), 1)
            self.assertEqual(log.count("Cannot read PostgreSQL"), 1)
            send.assert_not_called()
