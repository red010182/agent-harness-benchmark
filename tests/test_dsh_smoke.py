"""DeepSeek Harness side, small N: runs end to end, and the PG mirror equals the runtime's own log.

The mirror is fed from `session.event` notifications; the runtime persists its native
session.v4.jsonl.zstd. Every event (seq 0..last) must be in PG, byte-for-byte equal as JSON.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import zstandard

from bench.common import dbmetrics as db
from bench.common import procs
from bench.common.config import DEFAULT_SEED, PG_DSN
from bench.dsh.agent import new_run, run_conversation
from bench.dsh.pg_mirror import DshPgMirror

OUT = Path("results/test_dsh_smoke")


def native_log(home: Path) -> tuple[dict, list[dict]]:
    (f,) = list(home.rglob("session.v4.jsonl.zstd"))
    raw = zstandard.ZstdDecompressor().stream_reader(f.open("rb")).read().decode()
    lines = [json.loads(x) for x in raw.splitlines()]
    return lines[0], lines[1:]


@pytest.fixture(scope="module", params=["small", "fixed-0.8mb"])
def ran(request):
    OUT.mkdir(parents=True, exist_ok=True)
    with procs.fake_servers(OUT):
        procs.start_run(f"dsh_smoke_{request.param}", 3, request.param, DEFAULT_SEED, OUT)
        m = DshPgMirror(PG_DSN)
        m.setup()
        sid = f"smoke-{request.param}"
        with db.connect() as c:  # only this test's rows: experiment data in the table stays viewable
            c.execute("DELETE FROM dsh_session_event WHERE session_id=%s", (sid,))
        run = run_conversation(new_run(OUT, session_id=sid), on_event=m.on_event)
        m.close()
        llm, mcp = procs.llm_log(), procs.mcp_log()
    return run, m, llm, mcp


def test_completes(ran):
    run, m, llm, mcp = ran
    assert run.finish_reason == "completed"
    assert [r["kind"] for r in llm] == ["tool_use"] * 3 + ["final_text"]
    assert {r["side"] for r in llm} == {"dsh"}
    assert len([r for r in mcp if r["tool"] == "query_wafer"]) == 3
    assert not any(r["last_result_is_error"] for r in llm)
    assert m.errors == []


def test_mirror_equals_native_log(ran):
    run, m, _llm, _mcp = ran
    header, events = native_log(run.home)
    assert header["id"] == run.session_id
    rows = m.load(run.session_id)
    assert [r["seq"] for r in rows] == list(range(len(rows)))
    assert rows == events


def test_flush_once_per_step(ran):
    run, m, _llm, _mcp = ran
    steps = run.event_types["step/end"]
    assert steps == 4  # 3 tool steps + the final answer
    # one transaction per step, plus the turn/end tail
    assert len(m.appends) in (steps, steps + 1)
    assert sum(a.n_entries for a in m.appends) == sum(run.event_types.values())


def test_no_spill_files(ran):
    run, *_ = ran
    assert not [p for p in run.home.rglob("*") if p.is_file() and p.suffix == ".txt"]


async def test_base_spills_to_minio_reference_only(ran):
    """DSH-base: a large result is in MinIO; the model and the log hold only a short preview + locator,
    and read_object returns the full original."""
    import re

    from bench.common.procs import OBJECTS_MCP_URL
    from bench.da.mcp_tools import FabMCP
    run, m, llm, mcp = ran
    big = [r for r in mcp if r["tool"] == "query_wafer" and r["bytes"] > 80_000]
    if not big:
        pytest.skip("no result above the 20k-token threshold in this distribution")
    assert all(r["last_result_bytes"] < 4_000 for r in llm[1:])  # reference only, never the full result
    results = [e for e in m.load(run.session_id) if e["type"] == "tool/result"]
    text = results[0]["data"]["message"]["content"][0]["text"]
    m_loc = re.search(r"stored at: (s3://\S+)\. ", text)
    loc = m_loc.group(1) if m_loc else None
    assert loc, text[-300:]
    with procs.server("bench.mcp_objects.server", procs.OBJECTS_PORT, OUT / "mcp_objects_test.out"):
        async with FabMCP(OBJECTS_MCP_URL) as objects:
            full = await objects.call("read_object", {"handle": loc, "offset": 0, "limit": 10_000_000})
    assert len(full.encode()) == big[0]["bytes"]
