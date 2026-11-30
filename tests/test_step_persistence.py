"""Per-step persistence on the DA and SDK sides (decision 2026-11-26).

DA : StepBatchedPostgresSaver replays the official saver's statements once per agent step; the
     stored data must be what the official saver stores (same loaded state).
SDK: StepPgStore commits once per step: the full tool results (PostToolUse hook) + transcript
     entries; it must still satisfy the SDK's SessionStore conformance suite.
Every test uses its own thread/session/table, so experiment data in the DB stays viewable.
"""

from __future__ import annotations

import re
from pathlib import Path

import psycopg
import pytest
from claude_agent_sdk.testing import run_session_store_conformance
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

from bench.common import procs
from bench.common.config import DEFAULT_SEED, PG_DSN

OUT = Path("results/test_step_persistence")
N = 3


@pytest.fixture(scope="module")
def servers():
    OUT.mkdir(parents=True, exist_ok=True)
    with procs.fake_servers(OUT):
        yield OUT


def _norm(x) -> str:  # tool ids carry a per-run hash from the fake LLM
    return re.sub(r"toolu_fb(\d{6})_[0-9a-f]+", r"toolu_fb\1", str(x))


def _msgs(values):
    return [(type(m).__name__, _norm(m.content), [c["name"] for c in getattr(m, "tool_calls", []) or []])
            for m in values["messages"]]


def _files(values):
    return sorted((_norm(k), _norm(v["content"])) for k, v in values["files"].items())  # minus timestamps


async def test_da_step_saver_matches_official(servers):
    from bench.da.agent import load_state, run_conversation
    from bench.da.step_saver import StepBatchedPostgresSaver

    states = {}
    for name, cls in (("official", AsyncPostgresSaver), ("step", StepBatchedPostgresSaver)):
        procs.start_run(f"step_da_{name}", N, "fixed-0.8mb", DEFAULT_SEED, servers)
        thread = f"test-step-da-{name}"
        async with cls.from_conn_string(PG_DSN) as saver:
            await saver.setup()
            await saver.adelete_thread(thread)
            await run_conversation(thread, checkpointer=saver)
            if name == "step":
                await saver.aflush()
                flushes = saver.flushes
            states[name] = await load_state(thread, saver)
            await saver.adelete_thread(thread)
    assert _msgs(states["step"]) == _msgs(states["official"])
    assert _files(states["step"]) == _files(states["official"])
    assert len(flushes) == N + 1  # one per tool step + the final answer


async def test_sdk_step_store_conformance():
    from bench.sdk.step_store import StepPgStore

    async def fresh():
        s = StepPgStore(PG_DSN, table="sdk_session_entry_test", result_table="sdk_tool_result_test")
        await s.setup()
        c = await s._c()
        await c.execute("TRUNCATE sdk_session_entry_test, sdk_tool_result_test")
        return s

    await run_session_store_conformance(fresh)


async def test_sdk_full_results_in_db_per_step(servers):
    from bench.sdk.agent import new_run, run_conversation
    from bench.sdk.step_store import StepPgStore, step_options

    procs.start_run("step_sdk", N, "fixed-0.8mb", DEFAULT_SEED, servers)
    store = StepPgStore(PG_DSN, table="sdk_session_entry_test", result_table="sdk_tool_result_test")
    await store.setup()
    run = await run_conversation(new_run(servers), **step_options(store))
    await store.commit()
    await store.close()
    with psycopg.connect(PG_DSN) as c:
        texts = c.execute("SELECT content->0->>'text' FROM sdk_tool_result_test WHERE session_id=%s",
                          (run.session_id,)).fetchall()
    assert sorted(len(t.encode()) for (t,) in texts) == [800_000] * N  # full results, not previews
    per_step = [a for a in store.appends if a.types.get("tool_result(full)")]
    assert len(per_step) == N and all(a.types["tool_result(full)"] == 1 for a in per_step)
    assert run.result.subtype == "success"
