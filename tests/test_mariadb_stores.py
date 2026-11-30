"""MariaDB components: SDK SessionStore conformance, DA saver equivalence with InMemorySaver."""

from __future__ import annotations

import re
from pathlib import Path

import pytest
from claude_agent_sdk.testing import run_session_store_conformance

from bench.common import procs
from bench.common.config import DEFAULT_SEED
from bench.mariadb import conn

OUT = Path("results/test_mariadb")


@pytest.fixture(autouse=True, scope="module")
def _db():
    conn.use_database("bench_test")
    yield
    conn.use_database("bench")


async def test_sdk_store_conformance():
    from bench.mariadb.sdk_store import MariaDBStepStore

    async def fresh():
        s = MariaDBStepStore(entry_table="sdk_session_entry_test", result_table="sdk_tool_result_test")
        await s.setup()

        def trunc():
            with s._conn.cursor() as cur:
                cur.execute("TRUNCATE sdk_session_entry_test")
                cur.execute("TRUNCATE sdk_tool_result_test")
            s._conn.commit()
        await s._run(trunc)
        return s

    await run_session_store_conformance(fresh)


async def test_sdk_store_keeps_key_order():
    from bench.mariadb.sdk_store import MariaDBStepStore
    s = MariaDBStepStore(entry_table="sdk_session_entry_test", result_table="sdk_tool_result_test")
    await s.setup()
    key = {"project_key": "p-order", "session_id": "s-order"}
    await s.delete(key)
    e = {"type": "user", "uuid": "u-1", "message": {"content": [{"type": "text", "text": "x"}]}}
    await s.append(key, [e])
    back = await s.load(key)
    assert list(back[0]["message"]["content"][0]) == ["type", "text"]  # jsonb would give ["text", "type"]


def _norm(values):
    return [(type(m).__name__, re.sub(r"toolu_fb(\d{6})_[0-9a-f]+", r"\1", str(m.content)))
            for m in values["messages"]]


async def test_da_saver_matches_inmemory():
    from langgraph.checkpoint.memory import InMemorySaver

    from bench.da.agent import load_state, run_conversation
    from bench.mariadb.da_saver import MariaDBSaver
    OUT.mkdir(parents=True, exist_ok=True)
    with procs.fake_servers(OUT):
        procs.start_run("maria_da", 4, "fixed-0.8mb", DEFAULT_SEED, OUT)
        async with MariaDBSaver() as s:
            await s.adelete_thread("test-da")
            await run_conversation("test-da", checkpointer=s)
            await s.aflush()
            flushes = [f.bytes for f in s.flushes]
        async with MariaDBSaver() as s:
            got = await load_state("test-da", s)
            await s.adelete_thread("test-da")
        procs.start_run("maria_da_ref", 4, "fixed-0.8mb", DEFAULT_SEED, OUT)
        mem = InMemorySaver()
        await run_conversation("ref", checkpointer=mem)
        ref = await load_state("ref", mem)
    assert _norm(got) == _norm(ref)
    assert sorted(got.get("files", {})) and len(got["files"]) == len(ref["files"])
    assert len(flushes) == 5 and all(700_000 < b < 900_000 for b in flushes[:4])  # one step per commit
