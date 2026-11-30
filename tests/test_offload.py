"""Offload variants (decision 2026-11-26): >4,000 tokens (16,000 chars) -> MinIO, ~2 KB handle,
read_object returns the original; DA's `files` channel stays empty. Uses its own MinIO prefixes
and PG schema `offload_test`, so experiment data stays viewable."""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from bench.common import dbmetrics as db
from bench.common import offload, procs
from bench.common.config import DEFAULT_SEED
from bench.da.mcp_tools import FabMCP

OUT = Path("results/test_offload")
N = 3


@pytest.fixture(scope="module")
def servers():
    OUT.mkdir(parents=True, exist_ok=True)
    with procs.fake_servers(OUT):
        yield OUT


def test_core_threshold_and_roundtrip():
    offload.clear_prefix("test/core")
    off = offload.Offloader(prefix="test/core")
    small = "x" * offload.THRESHOLD_CHARS
    assert off.maybe_offload(small) == small and off.puts == []
    big = json.dumps({"v": "y" * 800_000})
    h = json.loads(off.maybe_offload(big))
    assert h["offloaded"] and h["chars"] == len(big) and len(json.dumps(h)) < 2_500
    assert "".join(off.read_object(h["handle"], o, 100_000) for o in range(0, len(big), 100_000)) == big
    assert offload.prefix_stats("test/core") == {"objects": 1, "bytes": len(big), "max_object_bytes": len(big)}


async def test_proxy_offloads_and_reads_back(servers):
    procs.start_run("off_proxy", 1, "fixed-0.8mb", DEFAULT_SEED, servers)
    offload.clear_prefix("test/proxy")
    procs.proxy_run("test/proxy")
    async with FabMCP(procs.FAKE_MCP_URL) as fab:
        original = await fab.call("query_wafer", {"wafer_id": "W1", "size_class": "fixed800k"})
    async with FabMCP(procs.PROXY_MCP_URL) as proxy:
        names = {t.name for t in (await proxy.client.list_tools()).tools}
        h = json.loads(await proxy.call("query_wafer", {"wafer_id": "W1", "size_class": "fixed800k"}))
        back = await proxy.call("read_object", {"handle": h["handle"], "offset": 0, "limit": 10_000_000})
        small = await proxy.call("get_status", {"wafer_id": "W1"})
    assert names == {"query_wafer", "get_status", "read_object"}
    assert back == original and len(original) == 800_000
    assert not small.startswith('{"offloaded"')
    assert [p["bytes"] for p in procs.proxy_stats()["puts"]] == [800_000]


async def test_da_offload_keeps_files_empty(servers):
    from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

    from bench.da.agent import load_state, run_conversation
    from bench.da.offload_mw import OffloadMiddleware

    procs.start_run("off_da", N, "fixed-0.8mb", DEFAULT_SEED, servers)
    offload.clear_prefix("test/da")
    mw = (OffloadMiddleware(offload.Offloader(prefix="test/da")),)
    dsn = db.use_schema("offload_test")
    try:
        async with AsyncPostgresSaver.from_conn_string(dsn) as saver:
            await saver.setup()
            await saver.adelete_thread("off-da")
            await run_conversation("off-da", checkpointer=saver, middleware=mw)
            values = await load_state("off-da", saver, middleware=mw)
            await saver.adelete_thread("off-da")
    finally:
        db.use_schema("public")
    assert values.get("files", {}) == {}
    tool_msgs = [m for m in values["messages"] if type(m).__name__ == "ToolMessage"]
    assert len(tool_msgs) == N and all(json.loads(m.content)["offloaded"] for m in tool_msgs)
    assert max(len(m.content) for m in tool_msgs) < 2_500
    assert offload.prefix_stats("test/da")["objects"] == N
    llm = procs.llm_log()
    assert "read_object" in llm[0]["tool_names_sample"]
