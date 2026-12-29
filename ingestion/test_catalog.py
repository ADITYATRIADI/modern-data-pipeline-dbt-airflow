"""Exercise polling against isolated DuckDB tables and an uncommitted PostgreSQL view."""
import os
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from uuid import uuid4

import duckdb
import psycopg2

from ingestion import catalog


class TestWatcher(unittest.TestCase):
    def test_poll_retries(self):
        with patch.object(catalog, "refresh", side_effect=[OSError(), False, True]) as refresh, \
             patch.object(catalog.time, "sleep", side_effect=[None, None, KeyboardInterrupt]) as sleep:
            with self.assertRaises(KeyboardInterrupt):
                catalog.watch(Path(".env"))
            self.assertEqual(refresh.call_count, 3)
            self.assertEqual([c.args for c in sleep.call_args_list], [(60,)] * 3)

    @unittest.skipUnless(os.getenv("CATALOG_TEST_DSN"), "Needs a test PostgreSQL database")
    def test_changes(self):
        pg = psycopg2.connect(os.environ["CATALOG_TEST_DSN"])
        self.addCleanup(pg.close)
        self.addCleanup(pg.rollback)
        with TemporaryDirectory() as tmp, duckdb.connect() as db, pg.cursor() as cur:
            files = Path(tmp)
            output = files / "index.html"
            for name in ["catalog.html", "dictionary.yml"]:
                shutil.copy(catalog.FILES / name, files)
            db.execute("CREATE SCHEMA gold")
            db.execute("CREATE TABLE gold.fct_sales (region VARCHAR)")
            cur.execute("CREATE SCHEMA IF NOT EXISTS reporting")
            with patch.object(catalog, "FILES", files):
                def update():
                    return catalog.generate(db, pg, "catalog_test", output)

                self.assertTrue(update())
                original = output.stat().st_mtime_ns
                db.execute("INSERT INTO gold.fct_sales VALUES ('private-value')")
                self.assertFalse(update())
                self.assertEqual(original, output.stat().st_mtime_ns)
                db.execute("ALTER TABLE gold.fct_sales ADD COLUMN example_metric INTEGER")
                self.assertTrue(update())
                self.assertIn("example_metric", output.read_text(encoding="utf-8"))
                view = "catalog_probe_" + uuid4().hex
                cur.execute(f"CREATE VIEW reporting.{view} AS SELECT 'a'::varchar(17) AS label")
                self.assertTrue(update())
                self.assertIn("character varying(17)", output.read_text(encoding="utf-8"))
                db.execute("ALTER TABLE gold.fct_sales ALTER COLUMN example_metric TYPE BIGINT")
                self.assertTrue(update())
                dictionary = files / "dictionary.yml"
                dictionary.write_text("example_metric: Reviewed metric\n")
                self.assertTrue(update())
                html = output.read_text(encoding="utf-8")
                self.assertIn("Reviewed metric", html)
                self.assertNotIn("private-value", html)
                dictionary.write_text("invalid: [")
                with self.assertRaises(catalog.yaml.YAMLError):
                    update()
                self.assertEqual(html, output.read_text(encoding="utf-8"))
                dictionary.write_text("{}")
                db.execute("ALTER TABLE gold.fct_sales DROP COLUMN example_metric")
                self.assertTrue(update())
                self.assertNotIn("example_metric", output.read_text(encoding="utf-8"))
