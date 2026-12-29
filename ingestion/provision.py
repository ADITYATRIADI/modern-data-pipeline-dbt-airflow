"""Provision empty local UAT and PROD databases. Never copy source records."""
from contextlib import closing
import argparse
from pathlib import Path
import secrets

from dotenv import dotenv_values
import psycopg2
from psycopg2 import sql

from ingestion.environment import DATABASES, ROOT


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--admin-file", required=True, type=Path)
    parser.add_argument("name", choices=["uat", "prod"])
    args = parser.parse_args()
    values = dotenv_values(args.admin_file)
    name = DATABASES[args.name]
    dest = ROOT / (".env." + args.name)
    admin = dict(host="localhost", user=values["DBT_MY_USER"], password=values["DBT_MY_PASSWORD"],
                 port=5432, connect_timeout=5)
    with closing(psycopg2.connect(dbname="postgres", **admin)) as pg, pg.cursor() as cur:
        pg.autocommit = True
        cur.execute("SELECT 1 FROM pg_roles WHERE rolname=%s UNION ALL SELECT 1 FROM pg_database WHERE datname=%s",
                    (name, name))
        if dest.exists() or cur.fetchone():
            raise SystemExit("Existing settings, login or database. No changes made.")
        layouts = {}
        for table in ("sales_data", "transactions"):
            cur.execute("""
                SELECT a.attname, format_type(a.atttypid,a.atttypmod), a.attnotnull
                FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid
                JOIN pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=%s AND c.relname=%s AND a.attnum>0 AND NOT a.attisdropped
                  AND c.relkind IN ('r','p') ORDER BY a.attnum
            """, (values["DBT_MY_SCHEMA"], table))
            layouts[table] = cur.fetchall()
            if not layouts[table]:
                raise SystemExit(f"Missing source layout for {table}")
        user = sql.Identifier(name)
        password = secrets.token_urlsafe(32)
        with dest.open("x", encoding="utf-8") as file:
            file.write(f"DBT_MY_USER={name}\nDBT_MY_PASSWORD={password}\nDBT_MY_SCHEMA=warehouse_source\nALERT_EMAIL_ENABLED=false\n")
        cur.execute(sql.SQL("CREATE ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD %s").format(user),
                    (password,))
        cur.execute(sql.SQL("CREATE DATABASE {} OWNER {} TEMPLATE template0").format(user, user))
        cur.execute(sql.SQL("REVOKE ALL ON DATABASE {} FROM PUBLIC").format(user))
    with closing(psycopg2.connect(host="localhost", port=5432, dbname=name, user=name,
                                  password=password, connect_timeout=5)) as pg, pg, pg.cursor() as cur:
        cur.execute("CREATE SCHEMA warehouse_source")
        for table, columns in layouts.items():
            definition = sql.SQL(", ").join(
                sql.SQL("{} {} {}").format(sql.Identifier(col), sql.SQL(kind),
                                           sql.SQL("NOT NULL" if required else ""))
                for col, kind, required in columns
            )
            cur.execute(sql.SQL("CREATE TABLE warehouse_source.{} ({})").format(sql.Identifier(table), definition))
    import duckdb
    folder = ROOT / "runtime" / args.name / "data"
    folder.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(folder / "warehouse.duckdb")) as db:
        db.execute("CREATE SCHEMA IF NOT EXISTS bronze; CREATE SCHEMA IF NOT EXISTS silver; CREATE SCHEMA IF NOT EXISTS gold")
    print(f"{name}: created two empty source tables and {dest.name}")


if __name__ == "__main__":
    main()
