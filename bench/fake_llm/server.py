"""Scripted fake of the Anthropic Messages API, shared by both harnesses.

Endpoints
  POST /v1/messages                 streaming (SSE) and non-streaming
  POST /v1/messages/count_tokens    returns the body-size token estimate
  POST /v1/chat/completions         OpenAI chat-completions wire (ADK via LiteLLM, OpenAI Agents SDK); same
                                    script, messages mapped onto the Anthropic shape (chat_to_anthropic)
  POST /_admin/script               reset run state: {run_id, n, distribution, seed, max_context_tokens?}
  POST /_admin/extend               raise the tool-call target (resume test): {n}
  GET  /_admin/log                  request records of the current run
  *                                 anything else is logged and answered 404

Script
  Requests whose `tools` contain a name ending in `query_wafer` follow the script:
  tool_use for step k (0-based) until k reaches n, then a final text answer.
  The step is derived from the conversation itself (tool_use ids encode it), so
  client retries are idempotent. Requests without that tool get a fixed short text.

usage.input_tokens = request body characters // 4 (UTF-8 decoded; equals bytes for ASCII JSON).
"""

from __future__ import annotations

import argparse
import hashlib
import re
import time
import zlib
from pathlib import Path
from typing import Any

import anyio
import orjson
import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response, StreamingResponse
from starlette.routing import Route

from bench.common.config import (
    DEFAULT_SEED,
    FAKE_LLM_HOST,
    FAKE_LLM_PORT,
    MAX_CONTEXT_TOKENS,
    TOOL_NAME,
    script_step,
)

FIXED_TEXT = "Acknowledged."
FINAL_TEXT = "All wafer queries are complete. Summary: the requested wafers were retrieved."
SUMMARY_TEXT = (
    "<analysis>Scripted benchmark conversation.</analysis>\n"
    "<summary>The user asked to query wafers with query_wafer. Earlier wafer queries completed; "
    "continue with the next wafer.</summary>"
)
# Markers of a summarization / compaction request (checked in the last user message):
#   Claude Code compaction: "CRITICAL: Respond with TEXT ONLY. Do NOT call any tools." (tools are still sent)
#   deepagents / LangChain SummarizationMiddleware: DEFAULT_SUMMARY_PROMPT ("Context Extraction Assistant")
SUMMARY_MARKERS = ("Respond with TEXT ONLY", "Do NOT call any tools", "Context Extraction Assistant")
TOOL_ID_RE = re.compile(r"^toolu_fb(\d{6})_")
RESULTS_DIR = Path("results/llm_requests")


class RunState:
    def __init__(self) -> None:
        self.reset({})

    def reset(self, cfg: dict[str, Any]) -> None:
        self.run_id: str = cfg.get("run_id", "default")
        self.n: int = int(cfg.get("n", 3))
        self.distribution: str = cfg.get("distribution", "small")
        self.seed: int = int(cfg.get("seed", DEFAULT_SEED))
        # default: enforce the model window like the real API; pass 0 / null to disable
        self.max_context_tokens: int | None = cfg.get("max_context_tokens", MAX_CONTEXT_TOKENS) or None
        # resume tests: record every tool_result in the history as {step: [bytes, crc32]}
        self.record_history: bool = bool(cfg.get("record_history", False))
        # crash tests: a tool_result that is an error (e.g. a crash closer) makes the script retry
        # that step once, like a model would; attempts > 0 get a distinct tool_use id
        self.retry_errors: bool = bool(cfg.get("retry_errors", False))
        self.retried: set[int] = set()
        self.attempts: dict[int, int] = {}
        self.max_step_issued: int = -1
        self.replay: dict[str, dict[str, Any]] = {}  # body sha256 -> response message (client retries)
        self.records: list[dict[str, Any]] = []
        self.t0 = time.time()
        log_dir = Path(cfg.get("log_dir", RESULTS_DIR))
        log_dir.mkdir(parents=True, exist_ok=True)
        self.log_path = log_dir / f"{self.run_id}.jsonl"
        self.log_path.write_bytes(b"")

    def record(self, rec: dict[str, Any]) -> None:
        rec["seq"] = len(self.records)
        rec["run_id"] = self.run_id
        self.records.append(rec)
        with self.log_path.open("ab") as f:
            f.write(orjson.dumps(rec) + b"\n")


STATE = RunState()


# ---------------------------------------------------------------- helpers


MESSAGES_API_FIELDS = {"model", "messages", "system", "tools", "tool_choice", "max_tokens", "stream", "metadata",
                       "temperature", "top_p", "top_k", "stop_sequences", "thinking", "context_management",
                       "output_config", "service_tier", "container", "mcp_servers", "betas"}


def detect_side(request: Request) -> str:
    side = request.headers.get("x-bench-side")
    if side:
        return side
    ua = request.headers.get("user-agent", "").lower()
    if "claude-cli" in ua or "claude-code" in ua:
        return "sdk"
    if "anthropic/python" in ua or "langchain-anthropic" in ua:
        return "da"
    if "deepseek-harness" in ua:
        return "dsh"
    return "unknown"


def find_tool(tools: list[dict[str, Any]]) -> str | None:
    for t in tools:
        name = t.get("name", "")
        if name == TOOL_NAME or name.endswith("__" + TOOL_NAME):
            return name
    return None


def _blocks(msg: dict[str, Any]) -> list[dict[str, Any]]:
    content = msg.get("content")
    return content if isinstance(content, list) else []


def _step_of(tool_use_id: str) -> int | None:
    m = TOOL_ID_RE.match(tool_use_id or "")
    return int(m.group(1)) if m else None


def history_results(messages: list[dict[str, Any]]) -> dict[str, list[int]]:
    """Every tool_result the model sees, keyed by script step: [bytes, crc32] of its canonical JSON,
    plus the content itself when it is small (<= 4 KB, e.g. offload handles) for diagnosis."""
    out: dict[str, list[int]] = {}
    for msg in messages:
        for b in _blocks(msg):
            if b.get("type") == "tool_result":
                s = _step_of(b.get("tool_use_id", ""))
                if s is not None:
                    # canonical JSON (sorted keys): jsonb stores keys sorted, so a store round trip
                    # may reorder them without changing the content
                    raw = orjson.dumps(b.get("content"), option=orjson.OPT_SORT_KEYS)
                    out[str(s)] = [len(raw), zlib.crc32(raw)] + ([raw.decode()] if len(raw) <= 4096 else [])
    return out


def analyze(messages: list[dict[str, Any]]) -> dict[str, Any]:
    """Pull out what the script and the log need from the conversation."""
    info: dict[str, Any] = {
        "last_results_steps": [],
        "last_result_bytes": 0,
        "last_result_is_error": False,
        "history_max_step": -1,
        "tool_result_blocks": 0,
        "last_user_text": "",
        "summary_request": False,
    }
    for msg in messages:
        for b in _blocks(msg):
            if b.get("type") == "tool_use":
                s = _step_of(b.get("id", ""))
                if s is not None:
                    info["history_max_step"] = max(info["history_max_step"], s)
            elif b.get("type") == "tool_result":
                info["tool_result_blocks"] += 1
    if messages and messages[-1].get("role") == "user":
        last = messages[-1]
        if isinstance(last.get("content"), str):
            info["last_user_text"] = last["content"][:160]
        for b in _blocks(last):
            if b.get("type") == "tool_result":
                s = _step_of(b.get("tool_use_id", ""))
                if s is not None:
                    info["last_results_steps"].append(s)
                info["last_result_bytes"] += len(orjson.dumps(b.get("content")))
                info["last_result_is_error"] |= bool(b.get("is_error"))
            elif b.get("type") == "text" and not info["last_user_text"]:
                info["last_user_text"] = b.get("text", "")[:160]
        texts = [last["content"]] if isinstance(last.get("content"), str) else [
            b.get("text", "") for b in _blocks(last) if b.get("type") == "text"]
        info["summary_request"] = any(m in t for t in texts for m in SUMMARY_MARKERS)
    return info


def next_step(info: dict[str, Any]) -> int:
    if STATE.retry_errors and info["last_result_is_error"] and info["last_results_steps"]:
        s = max(info["last_results_steps"])
        if s not in STATE.retried:
            STATE.retried.add(s)
            return s
    if info["last_results_steps"]:
        return max(info["last_results_steps"]) + 1
    if info["history_max_step"] >= 0:
        return info["history_max_step"] + 1
    # Fresh conversation, or history rewritten by compaction without our ids.
    return 0 if STATE.max_step_issued < 0 else STATE.max_step_issued + 1


def tool_use_id(step: int, attempt: int = 0) -> str:
    key = f"{STATE.run_id}:{STATE.seed}:{step}" + (f":{attempt}" if attempt else "")
    h = hashlib.sha256(key.encode()).hexdigest()[:16]
    return f"toolu_fb{step:06d}_{h}"


def build_message(model: str, content: list[dict[str, Any]], stop_reason: str, in_tok: int) -> dict[str, Any]:
    out_tok = max(1, len(orjson.dumps(content)) // 4)
    mid = "msg_fb" + hashlib.sha256(orjson.dumps([STATE.run_id, in_tok, content])).hexdigest()[:20]
    return {
        "id": mid,
        "type": "message",
        "role": "assistant",
        "model": model,
        "content": content,
        "stop_reason": stop_reason,
        "stop_sequence": None,
        "usage": {
            "input_tokens": in_tok,
            "output_tokens": out_tok,
            "cache_creation_input_tokens": 0,
            "cache_read_input_tokens": 0,
        },
    }


def sse(event: str, data: dict[str, Any]) -> bytes:
    return b"event: " + event.encode() + b"\ndata: " + orjson.dumps(data) + b"\n\n"


def stream_message(msg: dict[str, Any]) -> list[bytes]:
    start = dict(msg, content=[], stop_reason=None)
    start["usage"] = dict(msg["usage"], output_tokens=1)
    chunks = [sse("message_start", {"type": "message_start", "message": start}), sse("ping", {"type": "ping"})]
    for i, block in enumerate(msg["content"]):
        if block["type"] == "text":
            chunks.append(sse("content_block_start", {"type": "content_block_start", "index": i,
                                                      "content_block": {"type": "text", "text": ""}}))
            chunks.append(sse("content_block_delta", {"type": "content_block_delta", "index": i,
                                                      "delta": {"type": "text_delta", "text": block["text"]}}))
        else:  # tool_use
            chunks.append(sse("content_block_start", {"type": "content_block_start", "index": i,
                                                      "content_block": dict(block, input={})}))
            chunks.append(sse("content_block_delta", {"type": "content_block_delta", "index": i,
                                                      "delta": {"type": "input_json_delta",
                                                                "partial_json": orjson.dumps(block["input"]).decode()}}))
        chunks.append(sse("content_block_stop", {"type": "content_block_stop", "index": i}))
    chunks.append(sse("message_delta", {"type": "message_delta",
                                        "delta": {"stop_reason": msg["stop_reason"], "stop_sequence": None},
                                        "usage": {"output_tokens": msg["usage"]["output_tokens"]}}))
    chunks.append(sse("message_stop", {"type": "message_stop"}))
    return chunks


def error_response(status: int, etype: str, message: str) -> JSONResponse:
    return JSONResponse({"type": "error", "error": {"type": etype, "message": message}}, status_code=status)


def script_reply(model: str, body: bytes, info: dict[str, Any], tool: str | None, in_tok: int,
                 rec: dict[str, Any]) -> dict[str, Any]:
    """The scripted answer as an Anthropic-shaped message (shared by both wire formats)."""
    body_hash = hashlib.sha256(body).hexdigest()
    cached = STATE.replay.get(body_hash) if tool is not None else None
    if cached is not None:
        msg = cached["msg"]
        rec.update(cached["rec"], replay=True)
    elif info["summary_request"]:
        msg = build_message(model, [{"type": "text", "text": SUMMARY_TEXT}], "end_turn", in_tok)
        rec.update(kind="summary_request", step=None)
    elif tool is None:
        content = [{"type": "text", "text": FIXED_TEXT}]
        msg = build_message(model, content, "end_turn", in_tok)
        rec.update(kind="no_tool_text", step=None)
    else:
        step = next_step(info)
        if step >= STATE.n:
            content = [{"type": "text", "text": FINAL_TEXT}]
            msg = build_message(model, content, "end_turn", in_tok)
            rec.update(kind="final_text", step=step)
        else:
            args = script_step(STATE.seed, STATE.distribution, step)
            attempt = STATE.attempts.get(step, 0)
            STATE.attempts[step] = attempt + 1
            content = [{"type": "tool_use", "id": tool_use_id(step, attempt), "name": tool, "input": args}]
            msg = build_message(model, content, "tool_use", in_tok)
            STATE.max_step_issued = max(STATE.max_step_issued, step)
            rec.update(kind="tool_use", step=step, size_class=args["size_class"], wafer_id=args["wafer_id"])
        STATE.replay[body_hash] = {"msg": msg, "rec": {k: rec[k] for k in ("kind", "step", "size_class", "wafer_id") if k in rec}}
    return msg


# ---------------------------------------------------------------- OpenAI chat completions wire

CHAT_API_FIELDS = {"model", "messages", "tools", "tool_choice", "max_tokens", "max_completion_tokens", "stream",
                   "stream_options", "temperature", "top_p", "n", "stop", "seed", "user", "parallel_tool_calls",
                   "response_format", "frequency_penalty", "presence_penalty", "logprobs", "top_logprobs",
                   "logit_bias", "metadata", "store", "reasoning_effort", "service_tier", "modalities"}


def _chat_text(content: Any) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "".join(p.get("text", "") for p in content if isinstance(p, dict))
    return ""


def _chat_is_error(content: Any) -> bool:
    """OpenAI tool messages carry no is_error flag: treat {"error": …} or an MCP result with isError as one."""
    try:
        v = orjson.loads(_chat_text(content))
    except orjson.JSONDecodeError:
        return False
    return isinstance(v, dict) and (v.get("isError") is True or set(v) == {"error"})


def chat_to_anthropic(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Map chat-completions messages onto the Anthropic shape the script and history analysis read:
    assistant tool_calls -> tool_use blocks; consecutive role=tool messages -> one user message of
    tool_result blocks (content kept as sent, so CRCs compare what the harness actually sent)."""
    out: list[dict[str, Any]] = []
    for m in messages:
        role = m.get("role")
        if role == "assistant":
            blocks: list[dict[str, Any]] = []
            text = _chat_text(m.get("content"))
            if text:
                blocks.append({"type": "text", "text": text})
            for tc in m.get("tool_calls") or []:
                fn = tc.get("function") or {}
                try:
                    args = orjson.loads(fn.get("arguments") or "{}")
                except orjson.JSONDecodeError:
                    args = fn.get("arguments")
                blocks.append({"type": "tool_use", "id": tc.get("id", ""), "name": fn.get("name", ""), "input": args})
            out.append({"role": "assistant", "content": blocks})
        elif role == "tool":
            block = {"type": "tool_result", "tool_use_id": m.get("tool_call_id", ""), "content": m.get("content"),
                     "is_error": _chat_is_error(m.get("content"))}
            if out and out[-1]["role"] == "user" and isinstance(out[-1]["content"], list) and \
                    all(b.get("type") == "tool_result" for b in out[-1]["content"]):
                out[-1]["content"].append(block)
            else:
                out.append({"role": "user", "content": [block]})
        elif role == "user":
            c = m.get("content")
            out.append({"role": "user", "content": c if isinstance(c, str) else
                        [{"type": "text", "text": _chat_text(c)}]})
        # system / developer messages are not conversation turns
    return out


def chat_tool_names(tools: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [{"name": (t.get("function") or {}).get("name") or t.get("name", "")} for t in tools]


def anthropic_to_chat(msg: dict[str, Any]) -> dict[str, Any]:
    text = "".join(b["text"] for b in msg["content"] if b["type"] == "text")
    calls = [{"id": b["id"], "type": "function",
              "function": {"name": b["name"], "arguments": orjson.dumps(b["input"]).decode()}}
             for b in msg["content"] if b["type"] == "tool_use"]
    message: dict[str, Any] = {"role": "assistant", "content": text or None}
    if calls:
        message["tool_calls"] = calls
    u = msg["usage"]
    return {"id": "chatcmpl-" + msg["id"][6:], "object": "chat.completion", "created": int(time.time()),
            "model": msg["model"],
            "choices": [{"index": 0, "message": message, "finish_reason": "tool_calls" if calls else "stop",
                         "logprobs": None}],
            "usage": {"prompt_tokens": u["input_tokens"], "completion_tokens": u["output_tokens"],
                      "total_tokens": u["input_tokens"] + u["output_tokens"]}}


def stream_chat(chat: dict[str, Any], include_usage: bool) -> list[bytes]:
    base = {k: chat[k] for k in ("id", "created", "model")} | {"object": "chat.completion.chunk"}
    msg, finish = chat["choices"][0]["message"], chat["choices"][0]["finish_reason"]

    def chunk(delta: dict[str, Any], finish_reason: str | None = None, **extra: Any) -> bytes:
        c = base | {"choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason, "logprobs": None}]}
        return b"data: " + orjson.dumps(c | extra) + b"\n\n"

    out = [chunk({"role": "assistant", "content": ""})]
    if msg.get("content"):
        out.append(chunk({"content": msg["content"]}))
    for i, tc in enumerate(msg.get("tool_calls") or []):
        out.append(chunk({"tool_calls": [{"index": i, "id": tc["id"], "type": "function",
                                          "function": {"name": tc["function"]["name"], "arguments": ""}}]}))
        out.append(chunk({"tool_calls": [{"index": i, "function": {"arguments": tc["function"]["arguments"]}}]}))
    out.append(chunk({}, finish))
    if include_usage:
        out.append(b"data: " + orjson.dumps(base | {"choices": [], "usage": chat["usage"]}) + b"\n\n")
    out.append(b"data: [DONE]\n\n")
    return out


async def chat_completions(request: Request) -> Response:
    t_start = time.perf_counter()
    body = await request.body()
    data = await anyio.to_thread.run_sync(orjson.loads, body)
    msgs = await anyio.to_thread.run_sync(chat_to_anthropic, data.get("messages") or [])
    info = await anyio.to_thread.run_sync(analyze, msgs)
    history = await anyio.to_thread.run_sync(history_results, msgs) if STATE.record_history else None
    tools = chat_tool_names(data.get("tools") or [])
    tool = find_tool(tools)
    body_chars = len(body.decode("utf-8"))
    extra = {k: len(orjson.dumps(v)) for k, v in data.items() if k not in CHAT_API_FIELDS}
    in_tok = (body_chars - sum(extra.values())) // 4
    rec: dict[str, Any] = {
        "ts": time.time(), "mono": time.monotonic(), "t_rel": round(time.time() - STATE.t0, 4), "path": request.url.path,
        "wire": "openai-chat", "side": detect_side(request), "user_agent": request.headers.get("user-agent", ""),
        "stream": bool(data.get("stream")), "model": data.get("model"), "body_bytes": len(body),
        "body_chars": body_chars, "est_tokens": in_tok, "n_messages": len(data.get("messages") or []),
        "extra_fields_bytes": extra, "history_results": history, "n_tools": len(tools),
        "tool_names_sample": [t.get("name") for t in tools[:40]], "has_target_tool": tool is not None,
        "tool_result_blocks": info["tool_result_blocks"], "last_result_bytes": info["last_result_bytes"],
        "last_result_is_error": info["last_result_is_error"], "last_user_text": info["last_user_text"],
        "summary_request": info["summary_request"],
        "max_tokens": data.get("max_completion_tokens") or data.get("max_tokens"),
    }
    if STATE.max_context_tokens and in_tok > STATE.max_context_tokens:
        rec.update(kind="context_overflow", step=None, handle_ms=round((time.perf_counter() - t_start) * 1000, 2))
        STATE.record(rec)
        return JSONResponse({"error": {"message": f"prompt is too long: {in_tok} tokens > "
                                                  f"{STATE.max_context_tokens} maximum",
                                       "type": "invalid_request_error", "code": "context_length_exceeded"}},
                            status_code=400)
    msg = script_reply(data.get("model") or "fake-model", body, info, tool, in_tok, rec)
    rec["handle_ms"] = round((time.perf_counter() - t_start) * 1000, 2)
    STATE.record(rec)
    chat = anthropic_to_chat(msg)
    if data.get("stream"):
        chunks = stream_chat(chat, bool((data.get("stream_options") or {}).get("include_usage")))

        async def gen():
            for c in chunks:
                yield c

        return StreamingResponse(gen(), media_type="text/event-stream", headers={"cache-control": "no-cache"})
    return JSONResponse(chat)


# ---------------------------------------------------------------- handlers


async def messages(request: Request) -> Response:
    t_start = time.perf_counter()
    body = await request.body()
    data = await anyio.to_thread.run_sync(orjson.loads, body)
    msgs = data.get("messages") or []
    info = await anyio.to_thread.run_sync(analyze, msgs)
    history = await anyio.to_thread.run_sync(history_results, msgs) if STATE.record_history else None
    tools = data.get("tools") or []
    tool = find_tool(tools)
    body_chars = len(body.decode("utf-8"))
    # Non-Messages-API top-level fields (e.g. dsh's `dsh_session_log` request metadata) are not
    # model context: record their size, and leave them out of the token estimate.
    extra = {k: len(orjson.dumps(v)) for k, v in data.items() if k not in MESSAGES_API_FIELDS}
    in_tok = (body_chars - sum(extra.values())) // 4
    rec: dict[str, Any] = {
        "ts": time.time(), "mono": time.monotonic(),
        "t_rel": round(time.time() - STATE.t0, 4),
        "path": request.url.path,
        "side": detect_side(request),
        "user_agent": request.headers.get("user-agent", ""),
        "stream": bool(data.get("stream")),
        "model": data.get("model"),
        "body_bytes": len(body),
        "body_chars": body_chars,
        "est_tokens": in_tok,
        "n_messages": len(msgs),
        "extra_fields_bytes": extra,
        "history_results": history,
        "n_tools": len(tools),
        "tool_names_sample": [t.get("name") for t in tools[:40]],
        "has_target_tool": tool is not None,
        "tool_result_blocks": info["tool_result_blocks"],
        "last_result_bytes": info["last_result_bytes"],
        "last_result_is_error": info["last_result_is_error"],
        "last_user_text": info["last_user_text"],
        "summary_request": info["summary_request"],
        "max_tokens": data.get("max_tokens"),
    }

    if STATE.max_context_tokens and in_tok > STATE.max_context_tokens:
        rec.update(kind="context_overflow", step=None, handle_ms=round((time.perf_counter() - t_start) * 1000, 2))
        STATE.record(rec)
        return error_response(400, "invalid_request_error",
                              f"prompt is too long: {in_tok} tokens > {STATE.max_context_tokens} maximum")

    msg = script_reply(data.get("model") or "fake-model", body, info, tool, in_tok, rec)
    rec["handle_ms"] = round((time.perf_counter() - t_start) * 1000, 2)
    STATE.record(rec)
    if data.get("stream"):
        chunks = stream_message(msg)

        async def gen():
            for c in chunks:
                yield c

        return StreamingResponse(gen(), media_type="text/event-stream",
                                 headers={"cache-control": "no-cache", "request-id": msg["id"]})
    return JSONResponse(msg, headers={"request-id": msg["id"]})


async def count_tokens(request: Request) -> Response:
    body = await request.body()
    STATE.record({"ts": time.time(), "mono": time.monotonic(), "t_rel": round(time.time() - STATE.t0, 4), "path": request.url.path,
                  "side": detect_side(request), "kind": "count_tokens", "body_bytes": len(body),
                  "est_tokens": len(body.decode("utf-8")) // 4, "user_agent": request.headers.get("user-agent", "")})
    return JSONResponse({"input_tokens": len(body.decode("utf-8")) // 4})


async def admin_script(request: Request) -> Response:
    cfg = orjson.loads(await request.body() or b"{}")
    STATE.reset(cfg)
    return JSONResponse({"ok": True, "run_id": STATE.run_id, "n": STATE.n, "log_path": str(STATE.log_path)})


async def admin_extend(request: Request) -> Response:
    cfg = orjson.loads(await request.body() or b"{}")
    STATE.n = int(cfg["n"])
    return JSONResponse({"ok": True, "n": STATE.n})


async def admin_log(request: Request) -> Response:
    return Response(orjson.dumps(STATE.records), media_type="application/json")


async def catch_all(request: Request) -> Response:
    body = await request.body()
    STATE.record({"ts": time.time(), "mono": time.monotonic(), "t_rel": round(time.time() - STATE.t0, 4), "path": request.url.path,
                  "method": request.method, "side": detect_side(request), "kind": "unhandled",
                  "body_bytes": len(body), "user_agent": request.headers.get("user-agent", "")})
    return error_response(404, "not_found_error", f"fake server: no route {request.method} {request.url.path}")


app = Starlette(routes=[
    Route("/v1/messages", messages, methods=["POST"]),
    Route("/v1/messages/count_tokens", count_tokens, methods=["POST"]),
    Route("/v1/chat/completions", chat_completions, methods=["POST"]),
    Route("/_admin/script", admin_script, methods=["POST"]),
    Route("/_admin/extend", admin_extend, methods=["POST"]),
    Route("/_admin/log", admin_log, methods=["GET"]),
    Route("/{path:path}", catch_all, methods=["GET", "POST", "PUT", "DELETE", "HEAD", "PATCH"]),
])


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default=FAKE_LLM_HOST)
    ap.add_argument("--port", type=int, default=FAKE_LLM_PORT)
    a = ap.parse_args()
    uvicorn.run(app, host=a.host, port=a.port, log_level="warning", timeout_keep_alive=300)


if __name__ == "__main__":
    main()
