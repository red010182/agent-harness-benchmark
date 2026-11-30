"""MCP proxy for SDK-offload and DSH-offload (shared core: bench.common.offload).

Sits between the harness and the fake fab MCP server. It exposes the same tools (query_wafer,
get_status) plus read_object. Upstream results larger than 4,000 tokens (16,000 chars) are written
to MinIO, and the harness gets the ~2 KB handle instead.

Each upstream call opens its own MCP session to the fab server (a few ms on loopback); a session kept
open across request tasks would cross anyio task boundaries.

Admin (plain HTTP): POST /_admin/run {"prefix"}  -> new Offloader for this run's MinIO prefix
                    GET  /_admin/stats           -> MinIO puts of the current run
"""

from __future__ import annotations

import argparse
import asyncio

import orjson
import uvicorn
from mcp.server.mcpserver import MCPServer
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from bench.common.offload import READ_LIMIT_DEFAULT, Offloader
from bench.da.mcp_tools import FabMCP

PROXY_HOST, PROXY_PORT = "127.0.0.1", 18082
UPSTREAM = "http://127.0.0.1:18081/mcp"

STATE: dict = {"off": None}
mcp = MCPServer("fab", instructions="Synthetic fab data server (offloading proxy) for benchmarking.")


def _off() -> Offloader:
    if STATE["off"] is None:
        STATE["off"] = Offloader(prefix="default")
    return STATE["off"]


async def _upstream(name: str, args: dict) -> str:
    async with FabMCP(UPSTREAM) as fab:
        return await fab.call(name, args)


@mcp.tool(structured_output=False)
async def query_wafer(wafer_id: str, size_class: str) -> str:
    """Query parameters of one wafer (die map with bin, vt, idsat). size_class: tiny|medium|large|huge.
    Results over 4,000 tokens come back as a handle; read them with read_object."""
    text = await _upstream("query_wafer", {"wafer_id": wafer_id, "size_class": size_class})
    return await asyncio.to_thread(_off().maybe_offload, text)


@mcp.tool(structured_output=False)
async def get_status(wafer_id: str) -> str:
    """Get the processing status of one wafer (small response)."""
    text = await _upstream("get_status", {"wafer_id": wafer_id})
    return await asyncio.to_thread(_off().maybe_offload, text)


@mcp.tool(structured_output=False)
async def read_object(handle: str, offset: int = 0, limit: int = READ_LIMIT_DEFAULT) -> str:
    """Read characters [offset, offset+limit) of an offloaded tool result."""
    return await asyncio.to_thread(_off().read_object, handle, offset, limit)


@mcp.custom_route("/_admin/run", methods=["POST"])
async def admin_run(request: Request) -> Response:
    cfg = orjson.loads(await request.body() or b"{}")
    STATE["off"] = Offloader(prefix=cfg.get("prefix", "default"))
    return JSONResponse({"ok": True, "prefix": STATE["off"].prefix})


@mcp.custom_route("/_admin/stats", methods=["GET"])
async def admin_stats(request: Request) -> Response:
    off = _off()
    return Response(orjson.dumps({"prefix": off.prefix, "puts": [p.__dict__ for p in off.puts]}),
                    media_type="application/json")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default=PROXY_HOST)
    ap.add_argument("--port", type=int, default=PROXY_PORT)
    a = ap.parse_args()
    uvicorn.run(mcp.streamable_http_app(streamable_http_path="/mcp"), host=a.host, port=a.port,
                log_level="warning", timeout_keep_alive=300)


if __name__ == "__main__":
    main()
