"""DAT (deepagents on Temporal, PLAN.md phase 7) at small N on Temporal's local dev server (no Docker).

The fake MCP is used directly (no offloading proxy, so no MinIO); exp_dat runs the real conditions.
DAT-run needs MariaDB for DA's checkpoints and is skipped without it.
"""

from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path

import pytest
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment

from bench.common import procs
from bench.dat import worker as W
from bench.dat.graph import build_builder, guarded

OUT = Path("results/test_dat").resolve()
ROOT = Path(__file__).resolve().parents[1]
PROMPT = "Query the wafers one by one with query_wafer until you are told to stop."
CONTINUE = "Continue querying wafers with query_wafer until you are told to stop."


@pytest.fixture(scope="module")
def servers():
    OUT.mkdir(parents=True, exist_ok=True)
    with procs.server("bench.fake_llm.server", procs.FAKE_LLM_PORT, OUT / "fake_llm.out"), \
            procs.server("bench.fake_mcp.server", procs.FAKE_MCP_PORT, OUT / "fake_mcp.out"):
        yield OUT


@pytest.fixture
async def temporal():
    env = await WorkflowEnvironment.start_local()
    yield env
    await env.shutdown()


def mariadb_up() -> bool:
    try:
        from bench.mariadb import conn
        conn.connect().close()
        return True
    except Exception:
        return False


def kinds() -> list[str]:
    return [x["kind"] for x in procs.llm_log()]


def test_every_node_is_an_async_activity():
    b = build_builder([])
    assert set(b.nodes) >= {"model", "tools"}
    for name, spec in b.nodes.items():
        assert spec.metadata["execute_in"] == "activity", name
        assert spec.runnable.func is None and spec.runnable.afunc is not None, name
        assert spec.metadata["heartbeat_timeout"].total_seconds() > 0


async def test_node_errors_are_not_retried():
    async def boom(x):
        raise RuntimeError("model down")

    with pytest.raises(ApplicationError) as e:
        await guarded(boom)(1)
    assert e.value.non_retryable and "model down" in str(e.value)


async def test_step_run(servers, temporal):
    procs.start_run("dat_step_run", 4, "small", 1, servers)
    async with W.serve("step", procs.FAKE_MCP_URL, temporal.client) as info:
        c = info["client"]
        await W.start(c, "step", "t-step-run")
        txt = await W.turn(c, "step", "t-step-run", PROMPT)
        await W.close(c, "step", "t-step-run")
    k = kinds()
    assert txt and k.count("tool_use") == 4 and k[-1] == "final_text"
    d = await c.get_workflow_handle("t-step-run").describe()
    assert d.raw_description.workflow_execution_info.history_length > 4 * 2  # model + tools activities


async def test_step_restore_in_a_new_worker(servers, temporal):
    """Second turn on a new worker: the state comes back by replaying the history, unchanged."""
    procs.start_run("dat_step_restore", 3, "small", 1, servers, record_history=True)
    c = temporal.client
    async with W.serve("step", procs.FAKE_MCP_URL, c):
        await W.start(c, "step", "t-step-restore")
        await W.turn(c, "step", "t-step-restore", PROMPT)
    n_before = len(procs.llm_log())
    procs.extend_run(4)
    async with W.serve("step", procs.FAKE_MCP_URL, c):
        await W.turn(c, "step", "t-step-restore", CONTINUE)
        await W.close(c, "step", "t-step-restore")
    llm = procs.llm_log()
    pre, post = llm[n_before - 1]["history_results"], llm[n_before]["history_results"]
    assert pre and all(post[k][:2] == v[:2] for k, v in pre.items())
    k = kinds()
    assert k.count("tool_use") == 4 and k[-1] == "final_text"


@pytest.mark.parametrize("kind", ["step", pytest.param("run", marks=pytest.mark.skipif(
    not mariadb_up(), reason="MariaDB not running (docker compose up -d mariadb)"))])
async def test_crash(servers, temporal, kind):
    """SIGKILL the worker while call 3 hangs; a new worker process finishes with one call redone.
    DAT-run: the retried turn resumes DA's MariaDB checkpoint (its last AI message still has the tool call)."""
    n, k = 6, 3
    db = []
    if kind == "run":
        from bench.mariadb import conn
        from bench.mariadb import metrics as mdb
        conn.use_database("test_dat")
        mdb.reset(mdb.DA_TABLES)
        db = ["--database", "test_dat"]
    procs.start_run(f"dat_{kind}_crash", n, "small", 1, servers, retry_errors=True)
    procs.mcp_hang(k)
    addr = temporal.client.service_client.config.target_host
    env = {**os.environ, "PYTHONPATH": str(ROOT), "BENCH_TEMPORAL_ADDRESS": addr, "BENCH_DAT_HEARTBEAT_S": "2"}

    def spawn(tag: str) -> subprocess.Popen:
        return subprocess.Popen([sys.executable, "-m", "bench.dat.worker", kind, "--mcp-url", procs.FAKE_MCP_URL, *db],
                                cwd=ROOT, env=env, start_new_session=True, stderr=subprocess.STDOUT,
                                stdout=(servers / f"crash_{kind}_{tag}.log").open("wb"))

    c = temporal.client
    wid = f"t-{kind}-crash"
    p, p2 = spawn("a"), None
    try:
        await W.start(c, kind, wid)
        upd = asyncio.create_task(W.turn(c, kind, wid, PROMPT))
        deadline = time.time() + 120
        while not any(x.get("hung") for x in procs.mcp_log()):
            assert time.time() < deadline and p.poll() is None
            await asyncio.sleep(0.02)
        os.killpg(p.pid, signal.SIGKILL)
        p.wait()
        procs.mcp_hang(None)
        p2 = spawn("b")
        await asyncio.wait_for(upd, 120)
        await W.close(c, kind, wid)
    finally:
        procs.mcp_hang(None)
        for proc in (p, p2):
            if proc is not None and proc.poll() is None:
                os.killpg(proc.pid, signal.SIGKILL)
    per = Counter(x["wafer_id"] for x in procs.mcp_log() if x["tool"] == "query_wafer")
    assert sum(v - 1 for v in per.values()) == 1 and len(per) == n
    assert kinds()[-1] == "final_text"


@pytest.mark.skipif(not mariadb_up(), reason="MariaDB not running (docker compose up -d mariadb)")
async def test_run_two_turns(servers, temporal):
    from bench.mariadb import conn
    from bench.mariadb import metrics as mdb
    conn.use_database("test_dat")
    mdb.reset(mdb.DA_TABLES)
    procs.start_run("dat_run", 3, "small", 1, servers)
    c = temporal.client
    async with W.serve("run", procs.FAKE_MCP_URL, c) as info:
        await W.start(c, "run", "t-run")
        await W.turn(c, "run", "t-run", PROMPT)
        procs.extend_run(4)
        await W.turn(c, "run", "t-run", CONTINUE)
        await W.close(c, "run", "t-run")
        assert info["run_turn"].flushes
    k = kinds()
    assert k.count("tool_use") == 4 and k[-1] == "final_text"
