"""Fake fab MCP server over real streamable HTTP, through the mcp 2.x client and the DA adapter."""

from __future__ import annotations

import socket
import threading
import time

import httpx
import orjson
import pytest
import uvicorn
from mcp import Client
from mcp.client.streamable_http import streamable_http_client

from bench.common.config import SIZE_CLASSES
from bench.da.mcp_tools import FabMCP
from bench.fake_mcp.server import build_app, target_size, wafer_json


@pytest.fixture(scope="module")
def base_url():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(build_app(), host="127.0.0.1", port=port, log_level="warning"))
    t = threading.Thread(target=server.run, daemon=True)
    t.start()
    while not server.started:
        time.sleep(0.02)
    yield f"http://127.0.0.1:{port}"
    server.should_exit = True
    t.join(5)


def reset(base_url, tmp_path, seed=11):
    httpx.post(f"{base_url}/_admin/run", json={"run_id": "t", "seed": seed, "log_dir": str(tmp_path)}).raise_for_status()


@pytest.mark.parametrize("size_class", list(SIZE_CLASSES))
def test_payload_size_and_determinism(size_class):
    a = wafer_json(5, "W1", size_class)
    lo, hi = SIZE_CLASSES[size_class]
    assert lo <= len(a) <= hi
    assert len(a) == target_size(5, "W1", size_class)
    assert wafer_json(5, "W1", size_class) == a
    doc = orjson.loads(a)
    assert doc["wafer_id"] == "W1" and doc["die"] and {"x", "y", "bin", "vt", "idsat"} <= set(doc["die"][0])
    assert wafer_json(6, "W1", size_class) != a  # seed matters


async def test_tools_over_http(base_url, tmp_path):
    reset(base_url, tmp_path)
    async with FabMCP(f"{base_url}/mcp") as fab:
        tools = {t.name: t for t in await fab.langchain_tools()}
        assert set(tools) == {"query_wafer", "get_status"}
        out = await tools["query_wafer"].ainvoke({"wafer_id": "W9", "size_class": "tiny"})
        assert out == wafer_json(11, "W9", "tiny")
        st = await tools["get_status"].ainvoke({"wafer_id": "W9"})
        assert 150 <= len(st) <= 260
    log = httpx.get(f"{base_url}/_admin/log").json()
    assert [(r["tool"], r["bytes"]) for r in log] == [("query_wafer", len(out)), ("get_status", len(st))]
    assert (tmp_path / "t.jsonl").exists()


async def test_no_structured_content_duplicate(base_url, tmp_path):
    reset(base_url, tmp_path)
    async with Client(streamable_http_client(f"{base_url}/mcp", max_sse_event_size=None)) as c:
        r = await c.call_tool("query_wafer", {"wafer_id": "W1", "size_class": "tiny"})
    assert r.structured_content is None
    assert len(r.content) == 1


async def test_huge_20mb_passes_with_limit_disabled(base_url, tmp_path):
    reset(base_url, tmp_path)
    wid = next(f"H{i}" for i in range(500) if target_size(11, f"H{i}", "huge") > 19 * 1024 * 1024)
    async with FabMCP(f"{base_url}/mcp") as fab:
        out = await fab.call("query_wafer", {"wafer_id": wid, "size_class": "huge"})
    assert len(out) == target_size(11, wid, "huge") > 19 * 1024 * 1024


async def test_tool_call_response_is_json_not_sse(base_url, tmp_path):
    """mcp 2.3.0 MCPServer answers tools/call with application/json, so the client's SSE
    per-event limit (default 1 MiB) is not on this path: a >1 MiB result passes even with it set."""
    reset(base_url, tmp_path)
    async with FabMCP(f"{base_url}/mcp", max_sse_event_size=1024 * 1024) as fab:
        out = await fab.call("query_wafer", {"wafer_id": "L1", "size_class": "large"})
    assert len(out) == target_size(11, "L1", "large") > 1024 * 1024
