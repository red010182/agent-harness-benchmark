"""The schema files in db/schema/mariadb/ must match what each harness's code creates,
and every file must apply cleanly. Needs the MariaDB container (docker compose up -d mariadb)."""

from __future__ import annotations

import asyncio

import pytest

from bench.intel import db
from bench.mariadb import conn

pytestmark = pytest.mark.filterwarnings("ignore::DeprecationWarning")


def _ddl(database: str) -> dict[str, str]:
    c = conn.connect(database)
    try:
        with c.cursor() as cur:
            cur.execute("SHOW TABLES")
            out = {}
            for (t,) in cur.fetchall():
                cur.execute(f"SHOW CREATE TABLE `{t}`")
                out[t] = cur.fetchone()[1]
            return out
    finally:
        c.close()


def _fresh(name: str) -> str:
    c = conn.connect("bench")
    try:
        with c.cursor() as cur:
            cur.execute(f"DROP DATABASE IF EXISTS `{name}`")
            cur.execute(f"CREATE DATABASE `{name}` CHARACTER SET utf8mb4")
    finally:
        c.close()
    return name


def _drop(*names: str) -> None:
    c = conn.connect("bench")
    try:
        with c.cursor() as cur:
            for n in names:
                cur.execute(f"DROP DATABASE IF EXISTS `{n}`")
    finally:
        c.close()


def _create_with_code(name: str, database: str) -> None:
    if name == "da":
        from bench.mariadb.da_saver import MariaDBSaver
        s = MariaDBSaver(database)
        s.setup()
        s.close()
    elif name == "sdk":
        from bench.mariadb.sdk_store import MariaDBStepStore

        async def run() -> None:
            st = MariaDBStepStore(database)
            await st.setup()
            await st.close()
        asyncio.run(run())
    elif name == "dsh":
        from bench.mariadb import dsh_mirror
        c = conn.connect(database)
        with c.cursor() as cur:
            for d in dsh_mirror.DDL:
                cur.execute(d)
        c.close()
    elif name == "adk":
        from bench.mariadb.adk_store import AdkMariaStore

        async def run() -> None:
            a = AdkMariaStore(database)
            await a.service.create_session(app_name="probe", user_id="probe", session_id="probe")
            await a.service.db_engine.dispose()
        asyncio.run(run())
    elif name == "oai":
        from bench.oai.agent import create_tables
        create_tables(database, "LONGTEXT")


@pytest.mark.parametrize("name", ["da", "sdk", "dsh", "adk", "oai"])
def test_schema_file_matches_harness_code(name: str) -> None:
    from_file, from_code = f"intel_t_{name}_file", _fresh(f"intel_t_{name}_code")
    try:
        db.reset(name, from_file)
        _create_with_code(name, from_code)
        assert _ddl(from_file) == _ddl(from_code)
    finally:
        _drop(from_file, from_code)


def test_adk_schema_version_row() -> None:
    d = db.reset("adk", "intel_t_adk_meta")
    try:
        c = conn.connect(d)
        with c.cursor() as cur:
            cur.execute("SELECT `value` FROM adk_internal_metadata WHERE `key`='schema_version'")
            assert cur.fetchone() == ("1",)
        c.close()
    finally:
        _drop(d)


def test_shop_schema_applies() -> None:
    d = db.reset("shop", "intel_t_shop")
    try:
        assert set(_ddl(d)) == {
            "warehouses", "categories", "products", "customers", "coupons", "orders", "order_items",
            "inventory", "inventory_movements", "purchase_orders", "returns", "refunds",
            "product_reviews", "policies", "outbound_emails"}
    finally:
        _drop(d)
