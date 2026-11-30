"""PostgresSessionStore against the SDK's bundled conformance suite + uuid dedup."""

from __future__ import annotations

import psycopg
import pytest
from claude_agent_sdk.testing import run_session_store_conformance

from bench.common.config import PG_DSN
from bench.sdk.pg_session_store import PostgresSessionStore

TEST_TABLE = "sdk_session_entry_test"  # never the experiment table


async def fresh_store() -> PostgresSessionStore:
    s = PostgresSessionStore(PG_DSN, table=TEST_TABLE)
    await s.setup()
    c = await s._c()
    await c.execute(f"TRUNCATE {TEST_TABLE}")
    return s


@pytest.fixture(autouse=True)
def _require_pg():
    try:
        psycopg.connect(PG_DSN, connect_timeout=3).close()
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL not running (docker compose up -d)")


async def test_conformance():
    await run_session_store_conformance(fresh_store)


async def test_append_dedups_by_uuid():
    s = await fresh_store()
    key = {"project_key": "p", "session_id": "s"}
    await s.append(key, [{"type": "user", "uuid": "u1", "n": 1}, {"type": "title", "t": "x"}])
    await s.append(key, [{"type": "user", "uuid": "u1", "n": 1}, {"type": "title", "t": "x"}])  # retry
    assert await s.load(key) == [{"type": "user", "uuid": "u1", "n": 1}, {"type": "title", "t": "x"},
                                 {"type": "title", "t": "x"}]
    await s.close()
