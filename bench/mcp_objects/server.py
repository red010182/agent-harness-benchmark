"""MCP server with one tool, read_object: lets a harness read back a result stored in MinIO.

Used by DSH-base, whose spilled tool results live in MinIO (bench/dsh/plugins/spill-minio): the
model sees a preview plus an s3:// locator and reads the rest with read_object(handle, offset, limit).
"""

from __future__ import annotations

import argparse
import asyncio

import uvicorn
from mcp.server.mcpserver import MCPServer

from bench.common.offload import READ_LIMIT_DEFAULT
from bench.common.offload import read_object as _read

OBJECTS_HOST, OBJECTS_PORT = "127.0.0.1", 18083
mcp = MCPServer("objects", instructions="Read back tool results stored in object storage.")


@mcp.tool(structured_output=False)
async def read_object(handle: str, offset: int = 0, limit: int = READ_LIMIT_DEFAULT) -> str:
    """Read characters [offset, offset+limit) of a result stored at an s3:// handle."""
    return await asyncio.to_thread(_read, handle, offset, limit)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default=OBJECTS_HOST)
    ap.add_argument("--port", type=int, default=OBJECTS_PORT)
    a = ap.parse_args()
    uvicorn.run(mcp.streamable_http_app(streamable_http_path="/mcp"), host=a.host, port=a.port, log_level="warning")


if __name__ == "__main__":
    main()
