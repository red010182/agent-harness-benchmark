"""MariaDB connection settings shared by every MariaDB component (user decision 2026-11-27:
switch the benchmark DB from PostgreSQL to MariaDB, packet limit 64 MB).

Server: mariadb:11.4 from docker-compose.yml, max_allowed_packet=64M, ROW binlog on.
Driver: PyMySQL (pure Python, same driver for all three harnesses), client limit also 64 MiB.
Each experiment works in its own database (like a PG schema); use_database() switches it.
"""

from __future__ import annotations

import os

import pymysql

HOST = os.environ.get("BENCH_MARIADB_HOST", "127.0.0.1")
PORT = int(os.environ.get("BENCH_MARIADB_PORT", "53306"))
USER, PASSWORD = "bench", "bench"
MAX_PACKET = 64 * 1024 * 1024

DATABASE = "bench"  # current database; use_database() switches it


def connect(database: str | None = None, autocommit: bool = True) -> pymysql.connections.Connection:
    return pymysql.connect(host=HOST, port=PORT, user=USER, password=PASSWORD,
                           database=database or DATABASE, autocommit=autocommit, charset="utf8mb4",
                           max_allowed_packet=MAX_PACKET)


def use_database(name: str) -> str:
    """Create (if needed) and select the database every component uses from now on."""
    global DATABASE
    c = pymysql.connect(host=HOST, port=PORT, user=USER, password=PASSWORD, autocommit=True, charset="utf8mb4")
    try:
        with c.cursor() as cur:
            cur.execute(f"CREATE DATABASE IF NOT EXISTS `{name}` CHARACTER SET utf8mb4")
    finally:
        c.close()
    DATABASE = name
    return name
