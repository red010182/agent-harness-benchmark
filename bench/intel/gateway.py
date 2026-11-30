"""LLM gateway for the intelligence benchmark: every harness reaches Z.ai only through this proxy.

    /r/<run_id>/anthropic/<path>  ->  https://api.z.ai/api/anthropic/<path>   (DA, SDK, DSH)
    /r/<run_id>/openai/<path>     ->  https://api.z.ai/api/paas/v4/<path>      (ADK, OAI)

What it does to each request (decisions 2026-11-28):
  - model is forced to glm-5.3-flash. Z.ai's Anthropic endpoint silently accepts other names such as
    claude-sonnet-5-5 (Phase 0 probe), so a harness's own default model must never reach it.
  - max_tokens is forced to 16384 (the harnesses default to anything from 1,024 to 32,000).
  - reasoning effort is forced to low: OpenAI wire `reasoning_effort: "low"`; Anthropic wire
    `output_config: {"effort": "low"}` and any `thinking` field removed (Z.ai ignores `reasoning_effort`
    on that wire; `output_config.effort` works). The harnesses set thinking in five different ways.
  - auth: harnesses hold a dummy key; the gateway sends the real ZAI_API_KEY (from .env, never logged).
  - OpenAI streams get `stream_options.include_usage` so usage is always reported.
  - retries: 429 / 5xx / connection errors are retried here (before any byte reaches the harness), up to
    MAX_RETRIES with exponential backoff, the same for every harness. Harness-side retries are turned off.
  - accounting: one JSON line per request in results/intel/ledger.jsonl (run, wire, status, tokens, cost,
    latency, retries); the full request and response bodies go to results/intel/runs/<run>/llm/.
  - budget: when the ledger's total cost reaches BUDGET_USD, new requests get HTTP 402.

    uv run python -m bench.intel.gateway --port 18100
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import gzip
import os
import random
import threading
import time
from pathlib import Path
from typing import Any, AsyncIterator

import httpx
import orjson
import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response, StreamingResponse
from starlette.routing import Route

ROOT = Path(__file__).resolve().parents[2]
RESULTS = ROOT / "results" / "intel"
LEDGER = RESULTS / "ledger.jsonl"
UPSTREAM = {"anthropic": "https://api.z.ai/api/anthropic", "openai": "https://api.z.ai/api/paas/v4"}
MODEL = "glm-5.3-flash"
EFFORT = "low"
MAX_TOKENS = 16384
PRICE_IN, PRICE_OUT = 0.15 / 1e6, 0.50 / 1e6   # USD per token, Z.ai list price (2026-11-28); cached = input
BUDGET_USD = float(os.environ.get("INTEL_BUDGET_USD", "95"))
MAX_RETRIES = 6
CONCURRENCY = int(os.environ.get("INTEL_GATEWAY_CONCURRENCY", "8"))
RETRY_STATUS = {429, 500, 502, 503, 504, 529}


def load_key() -> str:
    if os.environ.get("ZAI_API_KEY"):
        return os.environ["ZAI_API_KEY"]
    for line in (ROOT / ".env").read_text().splitlines():
        if line.startswith("ZAI_API_KEY="):
            return line.split("=", 1)[1].strip()
    raise SystemExit("ZAI_API_KEY not set (.env)")


class Ledger:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.lock = threading.Lock()
        self.total = 0.0
        self.seq: dict[str, int] = {}
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists():
            for line in path.read_bytes().splitlines():
                if line.strip():
                    self.total += orjson.loads(line).get("cost_usd", 0.0)

    def next_seq(self, run: str) -> int:
        with self.lock:
            self.seq[run] = self.seq.get(run, 0) + 1
            return self.seq[run]

    def add(self, rec: dict[str, Any]) -> None:
        with self.lock:
            self.total += rec.get("cost_usd", 0.0)
            rec["total_usd"] = round(self.total, 6)
            with self.path.open("ab") as f:
                f.write(orjson.dumps(rec) + b"\n")


KEY = ""
LED: Ledger | None = None
SEM: asyncio.Semaphore | None = None
CLIENT: httpx.AsyncClient | None = None


def rewrite(wire: str, body: dict[str, Any]) -> dict[str, Any]:
    body["model"] = MODEL
    body["max_tokens"] = MAX_TOKENS          # same output ceiling for every harness
    if wire == "openai":
        body.pop("max_completion_tokens", None)
        body["reasoning_effort"] = EFFORT
        body.pop("thinking", None)
        if body.get("stream"):
            body["stream_options"] = {**(body.get("stream_options") or {}), "include_usage": True}
    else:
        body.pop("thinking", None)
        body["output_config"] = {**(body.get("output_config") or {}), "effort": EFFORT}
    return body


def upstream_headers(wire: str, req: Request) -> dict[str, str]:
    h = {"content-type": "application/json", "accept": req.headers.get("accept", "application/json")}
    if wire == "anthropic":
        h["x-api-key"] = KEY
        h["anthropic-version"] = req.headers.get("anthropic-version", "2023-06-01")
        if req.headers.get("anthropic-beta"):
            h["anthropic-beta"] = req.headers["anthropic-beta"]
    else:
        h["authorization"] = f"Bearer {KEY}"
    return h


def usage_of(wire: str, obj: dict[str, Any], acc: dict[str, int]) -> None:
    """Accumulate token usage from a JSON response or one SSE event."""
    if wire == "openai":
        u = obj.get("usage") or {}
        if u:
            acc["in"] = u.get("prompt_tokens", acc["in"])
            acc["out"] = u.get("completion_tokens", acc["out"])
            acc["cached"] = (u.get("prompt_tokens_details") or {}).get("cached_tokens", acc["cached"]) or 0
            acc["reasoning"] = (u.get("completion_tokens_details") or {}).get("reasoning_tokens", 0) or 0
        return
    u = obj.get("usage") or (obj.get("message") or {}).get("usage") or {}
    if u:
        if "input_tokens" in u:
            acc["in"] = max(acc["in"], u["input_tokens"] or 0)
        if "output_tokens" in u:
            acc["out"] = max(acc["out"], u["output_tokens"] or 0)
        acc["cached"] = max(acc["cached"], u.get("cache_read_input_tokens") or 0)


def save_body(run: str, seq: int, kind: str, data: bytes) -> None:
    d = RESULTS / "runs" / run / "llm"
    d.mkdir(parents=True, exist_ok=True)
    (d / f"{seq:04d}.{kind}.gz").write_bytes(gzip.compress(data, 3))


async def proxy(request: Request) -> Response:
    run, wire, path = request.path_params["run"], request.path_params["wire"], request.path_params["path"]
    if wire not in UPSTREAM:
        return JSONResponse({"error": f"unknown wire {wire}"}, status_code=404)
    raw = await request.body()
    if request.method != "POST" or not raw:
        return JSONResponse({"error": "only POST with a JSON body is proxied"}, status_code=404)
    if LED.total >= BUDGET_USD:
        return JSONResponse({"type": "error", "error": {"type": "budget_exceeded", "message":
                             f"benchmark budget of ${BUDGET_USD} reached"}}, status_code=402)
    body = rewrite(wire, orjson.loads(raw))
    data = orjson.dumps(body)
    seq = LED.next_seq(run)
    save_body(run, seq, "req.json", data)
    url = f"{UPSTREAM[wire]}/{path}"
    headers = upstream_headers(wire, request)
    stream = bool(body.get("stream"))
    rec: dict[str, Any] = {"run": run, "seq": seq, "wire": wire, "path": path, "stream": stream,
                           "req_bytes": len(data), "ts": time.time(), "retries": 0}
    t0 = time.monotonic()
    async with SEM:
        resp = None
        for attempt in range(MAX_RETRIES + 1):
            try:
                req = CLIENT.build_request("POST", url, content=data, headers=headers)
                resp = await CLIENT.send(req, stream=True)
                if resp.status_code not in RETRY_STATUS or attempt == MAX_RETRIES:
                    break
                await resp.aread()
                await resp.aclose()
            except httpx.TransportError as e:
                if attempt == MAX_RETRIES:
                    rec.update(status=599, error=f"{type(e).__name__}: {e}", ms=(time.monotonic() - t0) * 1000)
                    LED.add(rec)
                    return JSONResponse({"error": {"message": f"upstream unreachable: {e}"}}, status_code=502)
            rec["retries"] = attempt + 1
            await asyncio.sleep(min(30.0, 2 ** attempt) * (0.75 + random.random() / 2))
    rec["status"] = resp.status_code
    acc = {"in": 0, "out": 0, "cached": 0, "reasoning": 0}

    def finish(buf: bytes) -> None:
        save_body(run, seq, "resp.bin", buf)
        # Anthropic wire: input_tokens excludes cache reads; OpenAI wire: prompt_tokens includes them.
        # Z.ai's cached price is unknown, so cached tokens are charged at the input price (conservative).
        prompt = acc["in"] + acc["cached"] if wire == "anthropic" else acc["in"]
        cost = prompt * PRICE_IN + acc["out"] * PRICE_OUT
        rec.update(prompt_tokens=prompt, in_tokens=acc["in"], out_tokens=acc["out"], cached_tokens=acc["cached"],
                   reasoning_tokens=acc["reasoning"], cost_usd=round(cost, 8),
                   ms=round((time.monotonic() - t0) * 1000, 1), resp_bytes=len(buf))
        LED.add(rec)

    if not stream or resp.status_code != 200:
        buf = await resp.aread()
        await resp.aclose()
        try:
            usage_of(wire, orjson.loads(buf), acc)
        except orjson.JSONDecodeError:
            pass
        if resp.status_code != 200:
            rec["error"] = buf[:500].decode(errors="replace")
        finish(buf)
        return Response(buf, status_code=resp.status_code, media_type=resp.headers.get("content-type"))

    async def relay() -> AsyncIterator[bytes]:
        chunks: list[bytes] = []
        pending = b""
        try:
            async for chunk in resp.aiter_raw():
                chunks.append(chunk)
                pending += chunk
                *lines, pending = pending.split(b"\n")
                for line in lines:
                    if line.startswith(b"data:"):
                        payload = line[5:].strip()
                        if payload and payload != b"[DONE]":
                            try:
                                usage_of(wire, orjson.loads(payload), acc)
                            except orjson.JSONDecodeError:
                                pass
                yield chunk
        finally:
            await resp.aclose()
            finish(b"".join(chunks))

    return StreamingResponse(relay(), status_code=200, media_type=resp.headers.get("content-type"))


async def status(request: Request) -> Response:
    return JSONResponse({"ok": True, "total_usd": round(LED.total, 6), "budget_usd": BUDGET_USD})


@contextlib.asynccontextmanager
async def lifespan(app: Starlette) -> AsyncIterator[None]:
    global CLIENT, SEM
    CLIENT = httpx.AsyncClient(timeout=httpx.Timeout(600, connect=20))
    SEM = asyncio.Semaphore(CONCURRENCY)
    yield
    await CLIENT.aclose()


def build(ledger: Path = LEDGER) -> Starlette:
    global KEY, LED
    KEY, LED = load_key(), Ledger(ledger)
    return Starlette(routes=[Route("/_status", status), Route("/r/{run}/{wire}/{path:path}", proxy,
                                                              methods=["POST", "GET"])],
                     lifespan=lifespan)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=18100)
    a = ap.parse_args()
    uvicorn.run(build(), host="127.0.0.1", port=a.port, log_level="warning", timeout_keep_alive=600)


if __name__ == "__main__":
    main()
