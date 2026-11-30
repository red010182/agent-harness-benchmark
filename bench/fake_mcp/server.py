"""Synthetic fab MCP server (streamable HTTP), shared by both harnesses.

Tools
  query_wafer(wafer_id, size_class) -> str   synthetic wafer JSON; size from SIZE_CLASSES,
                                             content fully determined by (seed, wafer_id, size_class)
  get_status(wafer_id) -> str                ~200 bytes

Admin (plain HTTP, outside MCP)
  POST /_admin/run   {run_id, seed?, log_dir?}   reset call log
  GET  /_admin/log                               call records of the current run
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import os
import random
import threading
import time
from collections import OrderedDict
from pathlib import Path
from typing import Any

import orjson
import uvicorn
from mcp.server.mcpserver import MCPServer
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from bench.common.config import DEFAULT_SEED, SIZE_CLASSES

FAKE_MCP_HOST = "127.0.0.1"
FAKE_MCP_PORT = 18081
RESULTS_DIR = Path("results/mcp_calls")


class CallLog:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.reset({})

    def reset(self, cfg: dict[str, Any]) -> None:
        with self.lock:
            self.run_id = cfg.get("run_id", "default")
            self.seed = int(cfg.get("seed", DEFAULT_SEED))
            self.records: list[dict[str, Any]] = []
            self.hang_at: int | None = cfg.get("hang_at")  # crash tests: query_wafer call index that never returns
            self.n_query = 0
            log_dir = Path(cfg.get("log_dir", RESULTS_DIR))
            log_dir.mkdir(parents=True, exist_ok=True)
            self.path = log_dir / f"{self.run_id}.jsonl"
            self.path.write_bytes(b"")

    def add(self, rec: dict[str, Any]) -> None:
        with self.lock:
            rec.update(seq=len(self.records), run_id=self.run_id, ts=time.time(), mono=time.monotonic())
            self.records.append(rec)
            with self.path.open("ab") as f:
                f.write(orjson.dumps(rec) + b"\n")


LOG = CallLog()

# ------------------------------------------------------------------ payloads

_CACHE: OrderedDict[tuple, str] = OrderedDict()
_CACHE_MAX = 6


def target_size(seed: int, wafer_id: str, size_class: str) -> int:
    lo, hi = SIZE_CLASSES[size_class]
    return random.Random(f"size:{seed}:{wafer_id}:{size_class}").randint(lo, hi)


def wafer_json(seed: int, wafer_id: str, size_class: str) -> str:
    """Deterministic synthetic wafer JSON of (almost exactly) the target size."""
    key = (seed, wafer_id, size_class)
    if key in _CACHE:
        _CACHE.move_to_end(key)
        return _CACHE[key]
    if size_class not in SIZE_CLASSES:
        raise ValueError(f"unknown size_class {size_class!r}; expected one of {sorted(SIZE_CLASSES)}")
    target = target_size(seed, wafer_id, size_class)
    rng = random.Random(f"data:{seed}:{wafer_id}:{size_class}")
    lot = f"LOT{rng.randint(0, 99999):05d}"
    head = f'{{"wafer_id":"{wafer_id}","lot":"{lot}","size_class":"{size_class}","die":['
    tail = "]}"
    parts: list[str] = []
    size = len(head) + len(tail)
    i = 0
    side = 400
    while True:
        x, y = i % side, i // side
        d = (f'{{"x":{x},"y":{y},"bin":{rng.randint(1, 8)},"vt":{rng.uniform(0.3, 0.7):.6f},'
             f'"idsat":{rng.uniform(400, 900):.4f}}}')
        add = len(d) + (1 if parts else 0)
        if size + add > target - 16:  # leave room for the pad field
            break
        parts.append(d)
        size += add
        i += 1
    body = head + ",".join(parts) + tail
    # pad with a filler field so the payload hits the target size exactly
    pad = target - len(body)
    assert pad >= 9, (target, len(body))
    if pad >= 9:
        body = body[:-1] + f',"pad":"{"x" * (pad - 9)}"' + "}"
    _CACHE[key] = body
    if len(_CACHE) > _CACHE_MAX:
        _CACHE.popitem(last=False)
    return body


def status_json(wafer_id: str) -> str:
    h = hashlib.sha256(wafer_id.encode()).hexdigest()
    s = {"wafer_id": wafer_id, "state": "MEASURED", "tool": "PROBER-07", "recipe": "VT_IDSAT_STD",
         "updated": "2026-11-23T00:00:00Z", "checksum": h[:32], "note": "synthetic status record"}
    return orjson.dumps(s).decode()


# ------------------------------------------------------------------ server

mcp = MCPServer("fab", instructions="Synthetic fab data server for benchmarking.")

# Claude Code hint (read from the tool's _meta): keep results up to N chars inline instead of
# persisting them under tool-results/. The CLI caps it at 500_000. Unset = no hint (CLI default).
_MAX_RESULT = os.environ.get("FAB_MAX_RESULT_SIZE_CHARS")
QUERY_META = {"anthropic/maxResultSizeChars": int(_MAX_RESULT)} if _MAX_RESULT else None


HANG = asyncio.Event()  # set only to release a hung call after the test


@mcp.tool(structured_output=False, meta=QUERY_META)
async def query_wafer(wafer_id: str, size_class: str) -> str:
    """Query parameters of one wafer (die map with bin, vt, idsat). size_class: tiny|medium|large|huge."""
    with LOG.lock:
        idx = LOG.n_query
        LOG.n_query += 1
    if LOG.hang_at is not None and idx == LOG.hang_at:
        # crash tests: the call is received (its side effect may have happened) but never answers
        LOG.add({"tool": "query_wafer", "wafer_id": wafer_id, "size_class": size_class, "bytes": 0, "hung": True})
        await HANG.wait()
        raise RuntimeError("released hung call")
    t0 = time.perf_counter()
    out = await asyncio.to_thread(wafer_json, LOG.seed, wafer_id, size_class)
    LOG.add({"tool": "query_wafer", "wafer_id": wafer_id, "size_class": size_class,
             "bytes": len(out.encode()), "gen_ms": round((time.perf_counter() - t0) * 1000, 2)})
    return out


@mcp.tool(structured_output=False)
def get_status(wafer_id: str) -> str:
    """Get the processing status of one wafer (small response)."""
    out = status_json(wafer_id)
    LOG.add({"tool": "get_status", "wafer_id": wafer_id, "bytes": len(out.encode())})
    return out


@mcp.custom_route("/_admin/run", methods=["POST"])
async def admin_run(request: Request) -> Response:
    LOG.reset(orjson.loads(await request.body() or b"{}"))
    return JSONResponse({"ok": True, "run_id": LOG.run_id, "seed": LOG.seed})


@mcp.custom_route("/_admin/hang", methods=["POST"])
async def admin_hang(request: Request) -> Response:
    """{"at": k} hang the k-th query_wafer call (0-based); {"at": null} clear and release hung calls."""
    cfg = orjson.loads(await request.body() or b"{}")
    LOG.hang_at = cfg.get("at")
    if LOG.hang_at is None:
        HANG.set()
    else:
        HANG.clear()
    return JSONResponse({"ok": True, "hang_at": LOG.hang_at})


@mcp.custom_route("/_admin/log", methods=["GET"])
async def admin_log(request: Request) -> Response:
    with LOG.lock:
        return Response(orjson.dumps(LOG.records), media_type="application/json")


def build_app():
    return mcp.streamable_http_app(streamable_http_path="/mcp")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default=FAKE_MCP_HOST)
    ap.add_argument("--port", type=int, default=FAKE_MCP_PORT)
    a = ap.parse_args()
    uvicorn.run(build_app(), host=a.host, port=a.port, log_level="warning", timeout_keep_alive=300)


if __name__ == "__main__":
    main()
