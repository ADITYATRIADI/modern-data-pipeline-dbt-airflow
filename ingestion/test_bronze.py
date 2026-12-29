"""Integration test for the disposable PostgreSQL service in GitHub Actions."""
import os
import sqlite3
import unittest
from contextlib import closing
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import psycopg2
import pyarrow.parquet as pq
from ingestion.bronze import snapshot


@unittest.skipUnless(os.getenv("BRONZE_TEST_DSN"), "Requires a temporary PostgreSQL database")
class BronzeTest(unittest.TestCase):
    def test_incremental_corrections_deletions_and_rollback(self):
        with closing(psycopg2.connect(os.environ["BRONZE_TEST_DSN"])) as conn, TemporaryDirectory() as tmp:
            root = Path(tmp)
            day = date(2026, 1, 2)

            def change(statement):
                conn.set_session(readonly=False)
                with conn, conn.cursor() as cur:
                    cur.execute(statement)

            change("""
                CREATE TEMP TABLE sales_data (line integer, value real);
                INSERT INTO sales_data VALUES (1, 1.1), (1, 1.1), (2, NULL);
                CREATE TEMP TABLE transactions (transaction_id varchar, amount integer);
                INSERT INTO transactions VALUES ('a',10), ('b',20);
            """)
            first = snapshot(conn, "pg_temp", root, date(2026, 1, 1))
            self.assertEqual(first["sales_data"]["rows"], 3)
            same = snapshot(conn, "pg_temp", root, day)
            self.assertEqual(sum(v["fetched"] for v in same.values()), 0)
            change("""
                INSERT INTO sales_data VALUES (1, 1.1);
                UPDATE transactions SET amount=11 WHERE transaction_id='a';
                DELETE FROM transactions WHERE transaction_id='b';
                INSERT INTO transactions VALUES ('c',12);
            """)
            delta = snapshot(conn, "pg_temp", root, day)
            self.assertEqual(delta["sales_data"]["fetched"], 0)
            self.assertEqual(delta["sales_data"]["added"], 1)
            self.assertEqual(delta["transactions"]["removed"], 2)
            self.assertEqual(delta["transactions"]["fetched"], 2)
            path = root / "transactions/ingestion_date=2026-01-02/transactions.parquet"
            self.assertEqual(sorted(pq.ParquetFile(path).read()["amount"].to_pylist()), [11, 12])
            change("DELETE FROM sales_data; INSERT INTO transactions VALUES (' a ', 99)")
            with self.assertRaisesRegex(ValueError, "duplicate"):
                snapshot(conn, "pg_temp", root, day)
            with closing(sqlite3.connect(root / "_ingestion.sqlite")) as db:
                self.assertEqual(db.execute("SELECT max(run_id) FROM checkpoints").fetchone()[0], 3)
                self.assertEqual(db.execute("SELECT status FROM audit WHERE run_id=4").fetchone()[0], "failed")
            change("DELETE FROM transactions WHERE amount=99")
            retry = snapshot(conn, "pg_temp", root, day)
            self.assertEqual(retry["sales_data"]["removed"], 4)
            self.assertEqual(retry["transactions"]["fetched"], 0)
            refresh = snapshot(conn, "pg_temp", root, day, full_refresh=True)
            self.assertEqual(refresh["transactions"]["fetched"], 2)

    def test_retry_empty_and_invalid_schema(self):
        with closing(psycopg2.connect(os.environ["BRONZE_TEST_DSN"])) as conn, TemporaryDirectory() as tmp:
            with conn, conn.cursor() as cur:
                cur.execute('CREATE TEMP TABLE sales_data ("ID" integer, amount real, label varchar)')
                cur.execute("INSERT INTO sales_data VALUES (1, 2.5, NULL), (2, NULL, 'sample')")
                cur.execute("CREATE TEMP TABLE transactions (id integer)")
            root = Path(tmp)
            day = date(2026, 1, 1)
            for _ in range(2):
                snapshot(conn, "pg_temp", root, day)
            files = {p.stem: p for p in root.rglob("*.parquet")}
            self.assertEqual(len(list(root.rglob("*.parquet"))), 2)
            self.assertEqual(pq.ParquetFile(files["transactions"]).metadata.num_rows, 0)
            rows = pq.ParquetFile(files["sales_data"]).read().to_pylist()
            self.assertIn({"ID": 1, "amount": 2.5, "label": None}, rows)
            previous = files["sales_data"].read_bytes()
            conn.set_session(readonly=False)
            with conn, conn.cursor() as cur:
                cur.execute("DELETE FROM pg_temp.sales_data")
                cur.execute("ALTER TABLE pg_temp.transactions ADD COLUMN invalid boolean")
            with self.assertRaisesRegex(ValueError, "Unsupported type"):
                snapshot(conn, "pg_temp", root, day)
            self.assertEqual(previous, files["sales_data"].read_bytes())
