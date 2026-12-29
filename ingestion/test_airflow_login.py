"""Login configuration tests using only temporary credentials."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import yaml

from ingestion.airflow_login import initialize, USERS


class AirflowLoginTest(unittest.TestCase):
    def test_credentials(self):
        with TemporaryDirectory() as tmp:
            folder = Path(tmp)
            values = set()
            for name in ("dev", "uat", "prod"):
                path = folder / name
                initialize(path, USERS, "false")
                saved = path.read_bytes()
                initialize(path, USERS, "false")
                self.assertEqual(path.read_bytes(), saved)
                values.update(json.loads(saved).values())
            self.assertEqual(len(values), 6)
            for value in ("{}", "bad json", '{"operator":"test","reader":"test"}'):
                path.write_text(value)
                with self.assertRaises(ValueError):
                    initialize(path, USERS, "false")
                self.assertEqual(path.read_text(), value)
            with self.assertRaises(ValueError):
                initialize(folder / "unsafe", USERS, "true")

    def test_compose(self):
        root = Path(__file__).resolve().parents[1]
        services = yaml.safe_load((root / "compose.yaml").read_text())["services"]
        settings = services["airflow"]["environment"]
        self.assertEqual(settings["AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS"], "false")
        self.assertEqual(settings["AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS"], USERS)
        self.assertEqual(services["airflow"]["ports"], ["127.0.0.1:${PIPELINE_PORT:-8080}:8080"])
        self.assertIn("airflow-state:/opt/airflow/state", services["airflow"]["volumes"])
        for name, service in services.items():
            if name != "airflow":
                self.assertNotIn("/opt/airflow/auth", str(service))
