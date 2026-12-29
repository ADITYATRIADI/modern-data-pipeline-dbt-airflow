"""Environment routing and read-only catalog drift tests."""
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from ingestion.environment import settings
from ingestion.validate_catalog import compare


class EnvironmentTest(unittest.TestCase):
    def test_routing(self):
        with TemporaryDirectory() as tmp, patch.dict(os.environ, {
            "DBT_MY_USER": "wrong", "SMTP_PASSWORD": "wrong", "DBT_IN_DOCKER": "1",
            "BRONZE_ROOT": "wrong", "RECOVERY_DBT_TARGET": "wrong"
        }):
            file = Path(tmp) / "config"
            for name, port in [("uat", "8081"), ("prod", "8082")]:
                file.write_text(f"DBT_MY_USER=dbt_{name}\nDBT_MY_PASSWORD=test\nDBT_MY_SCHEMA=warehouse_source\n")
                env = settings(name, file)
                self.assertEqual(env["DBT_DATABASE"], "dbt_" + name)
                self.assertEqual(env["DBT_MY_USER"], "dbt_" + name)
                self.assertEqual(env["PIPELINE_PORT"], port)
                self.assertTrue(env["DBT_WAREHOUSE"].endswith(f"/runtime/{name}/data/warehouse.duckdb"))
                for key in ("SMTP_PASSWORD", "DBT_IN_DOCKER", "BRONZE_ROOT", "RECOVERY_DBT_TARGET"):
                    self.assertNotIn(key, env)
                for wrong in {"dev", "uat", "prod"} - {name}:
                    with self.assertRaises(SystemExit):
                        settings(wrong, file)

    def test_drift(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "index.html"
            raw = '<script type="application/json" id="catalog">[{"columns":[["old"]]}]</script>'
            path.write_text(raw)
            self.assertEqual(compare(path, [{"columns": [["old"]]}]), (1, 1))
            with self.assertRaises(ValueError):
                compare(path, [{"columns": [["new"]]}])
            self.assertEqual(path.read_text(), raw)
