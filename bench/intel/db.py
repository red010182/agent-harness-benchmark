"""Databases for the harness intelligence benchmark (plan: docs/intelligence_benchmark_plan.md).

One MariaDB database per harness (user decision 2026-11-28), plus intel_shop for the e-commerce data.
The schema files in db/schema/mariadb/ are the source of truth:
  - da/sdk/dsh/adk/oai.sql: dumped from the tables each harness's own code creates
    (tests/test_intel_db.py checks they still match the code).
  - shop.sql: hand-written e-commerce schema (no data yet; the generator is Phase 1 work).
OAI uses LONGTEXT for message_data (the official TEXT column fails above 64 KB, see adk_oai.md).

    uv run python -m bench.intel.db reset            # drop + recreate every intel_* database
    uv run python -m bench.intel.db reset --only da,shop
    uv run python -m bench.intel.db status
"""

from __future__ import annotations

import argparse
import re
from pathlib import Path

from bench.mariadb import conn

ROOT = Path(__file__).resolve().parents[2]
SCHEMA_DIR = ROOT / "db" / "schema" / "mariadb"
DATABASES = {k: f"intel_{k}" for k in ("da", "sdk", "dsh", "adk", "oai", "shop")}

_COMMENT = re.compile(r"--[^\n]*")


def statements(sql: str) -> list[str]:
    """Split a schema file into statements. Our files have no ';' or '--' inside string literals."""
    return [s.strip() for s in _COMMENT.sub("", sql).split(";") if s.strip()]


def reset(name: str, database: str | None = None) -> str:
    """Drop and recreate one database from its schema file. Returns the database name."""
    database = database or DATABASES[name]
    sql = (SCHEMA_DIR / f"{name}.sql").read_text(encoding="utf-8")
    c = conn.connect("bench")
    try:
        with c.cursor() as cur:
            cur.execute(f"DROP DATABASE IF EXISTS `{database}`")
            cur.execute(f"CREATE DATABASE `{database}` CHARACTER SET utf8mb4")
            cur.execute(f"USE `{database}`")
            for s in statements(sql):
                cur.execute(s)
    finally:
        c.close()
    return database


def status() -> list[tuple[str, str, int]]:
    c = conn.connect("bench")
    try:
        with c.cursor() as cur:
            cur.execute("SELECT table_schema, table_name, table_rows FROM information_schema.tables "
                        "WHERE table_schema LIKE 'intel\\_%%' ORDER BY 1, 2")
            return list(cur.fetchall())
    finally:
        c.close()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["reset", "status"])
    ap.add_argument("--only", default="", help="comma-separated subset of " + ",".join(DATABASES))
    a = ap.parse_args()
    if a.cmd == "reset":
        names = a.only.split(",") if a.only else list(DATABASES)
        for n in names:
            print("reset", reset(n))
    for schema, table, rows in status():
        print(f"{schema:12} {table:24} {rows}")


if __name__ == "__main__":
    main()
