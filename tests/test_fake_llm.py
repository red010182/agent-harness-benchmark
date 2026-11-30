"""Fake LLM server, exercised through the real `anthropic` client (stream and non-stream)."""

from __future__ import annotations

import socket
import threading
import time

import anthropic
import httpx
import pytest
import uvicorn

from bench.common.config import FAKE_API_KEY, script_step
from bench.fake_llm.server import FINAL_TEXT, FIXED_TEXT, app

TOOLS = [
    {"name": "Read", "description": "x", "input_schema": {"type": "object", "properties": {}}},
    {"name": "mcp__fab__query_wafer", "description": "q", "input_schema": {
        "type": "object",
        "properties": {"wafer_id": {"type": "string"}, "size_class": {"type": "string"}},
        "required": ["wafer_id", "size_class"]}},
]


@pytest.fixture(scope="module")
def base_url():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
    t = threading.Thread(target=server.run, daemon=True)
    t.start()
    while not server.started:
        time.sleep(0.02)
    yield f"http://127.0.0.1:{port}"
    server.should_exit = True
    t.join(5)


@pytest.fixture
def client(base_url):
    return anthropic.Anthropic(base_url=base_url, api_key=FAKE_API_KEY, max_retries=0)


def script(base_url, tmp_path, **cfg):
    cfg.setdefault("run_id", "t")
    cfg["log_dir"] = str(tmp_path)
    r = httpx.post(f"{base_url}/_admin/script", json=cfg)
    r.raise_for_status()


def log(base_url):
    return httpx.get(f"{base_url}/_admin/log").json()


def run_loop(client, stream: bool, n: int):
    msgs = [{"role": "user", "content": "Query the wafers."}]
    tool_uses = []
    for _ in range(n + 2):
        kw = dict(model="claude-sonnet-4-5-20250929", max_tokens=1024, tools=TOOLS, messages=msgs)
        if stream:
            with client.messages.stream(**kw) as s:
                resp = s.get_final_message()
        else:
            resp = client.messages.create(**kw)
        msgs.append({"role": "assistant", "content": [b.model_dump(exclude_none=True) for b in resp.content]})
        if resp.stop_reason != "tool_use":
            return resp, tool_uses
        tu = resp.content[0]
        tool_uses.append(tu)
        msgs.append({"role": "user", "content": [
            {"type": "tool_result", "tool_use_id": tu.id, "content": "x" * 1000}]})
    raise AssertionError("script never finished")


@pytest.mark.parametrize("stream", [False, True])
def test_scripted_tool_loop(base_url, tmp_path, client, stream):
    script(base_url, tmp_path, n=4, distribution="realistic", seed=7)
    final, tool_uses = run_loop(client, stream, 4)
    assert final.content[0].text == FINAL_TEXT
    assert [t.name for t in tool_uses] == ["mcp__fab__query_wafer"] * 4
    assert [t.input for t in tool_uses] == [script_step(7, "realistic", i) for i in range(4)]
    recs = log(base_url)
    assert [r["kind"] for r in recs] == ["tool_use"] * 4 + ["final_text"]
    for r in recs:
        assert r["est_tokens"] == r["body_chars"] // 4
        assert r["stream"] is stream
    # bodies grow as tool results accumulate
    assert recs[-1]["body_bytes"] > recs[0]["body_bytes"] + 4000
    assert recs[1]["last_result_bytes"] > 1000
    assert (tmp_path / "t.jsonl").read_text().count("\n") == 5


def test_usage_reported_to_client(base_url, tmp_path, client):
    script(base_url, tmp_path, n=1)
    resp = client.messages.create(model="m", max_tokens=10, tools=TOOLS,
                                  messages=[{"role": "user", "content": "go"}])
    assert resp.usage.input_tokens == log(base_url)[-1]["body_bytes"] // 4


def test_no_tools_gets_fixed_text(base_url, tmp_path, client):
    script(base_url, tmp_path, n=3)
    resp = client.messages.create(model="m", max_tokens=10, messages=[{"role": "user", "content": "title?"}])
    assert resp.content[0].text == FIXED_TEXT
    assert log(base_url)[-1]["kind"] == "no_tool_text"


def test_retry_is_idempotent(base_url, tmp_path, client):
    script(base_url, tmp_path, n=3)
    kw = dict(model="m", max_tokens=10, tools=TOOLS, messages=[{"role": "user", "content": "go"}])
    a = client.messages.create(**kw)
    b = client.messages.create(**kw)
    assert a.content[0].id == b.content[0].id
    assert a.content[0].input == b.content[0].input


def test_extend_for_resume(base_url, tmp_path, client):
    script(base_url, tmp_path, n=2)
    final, tool_uses = run_loop(client, False, 2)
    assert len(tool_uses) == 2
    httpx.post(f"{base_url}/_admin/extend", json={"n": 3}).raise_for_status()
    history = [{"role": "user", "content": "Query the wafers."}]
    for tu in tool_uses:
        history += [{"role": "assistant", "content": [tu.model_dump(exclude_none=True)]},
                    {"role": "user", "content": [{"type": "tool_result", "tool_use_id": tu.id, "content": "x"}]}]
    history += [{"role": "assistant", "content": [{"type": "text", "text": FINAL_TEXT}]},
                {"role": "user", "content": "One more wafer please."}]
    resp = client.messages.create(model="m", max_tokens=10, tools=TOOLS, messages=history)
    assert resp.stop_reason == "tool_use"
    assert resp.content[0].input == script_step(20261123, "small", 2)


def test_count_tokens(base_url, tmp_path, client):
    script(base_url, tmp_path, n=1)
    r = client.messages.count_tokens(model="m", messages=[{"role": "user", "content": "hello"}])
    assert r.input_tokens == log(base_url)[-1]["body_bytes"] // 4 > 0


def test_context_overflow_optional(base_url, tmp_path, client):
    script(base_url, tmp_path, n=3, max_context_tokens=100)
    with pytest.raises(anthropic.BadRequestError, match="prompt is too long"):
        client.messages.create(model="m", max_tokens=10, tools=TOOLS,
                               messages=[{"role": "user", "content": "y" * 2000}])
    assert log(base_url)[-1]["kind"] == "context_overflow"


def test_unknown_route_logged(base_url, tmp_path):
    script(base_url, tmp_path, n=1)
    assert httpx.get(f"{base_url}/v1/models").status_code == 404
    assert log(base_url)[-1]["kind"] == "unhandled"


@pytest.mark.parametrize("prompt", [
    "CRITICAL: Respond with TEXT ONLY. Do NOT call any tools.\n\nSummarize.",  # Claude Code compaction
    "<role>\nContext Extraction Assistant\n</role>\n...",                      # deepagents summarization
])
def test_summary_request_gets_text_even_with_tools(base_url, tmp_path, client, prompt):
    script(base_url, tmp_path, n=3)
    resp = client.messages.create(model="m", max_tokens=10, tools=TOOLS,
                                  messages=[{"role": "user", "content": [{"type": "text", "text": prompt}]}])
    assert resp.stop_reason == "end_turn" and "<summary>" in resp.content[0].text
    assert log(base_url)[-1]["kind"] == "summary_request"


def test_after_compaction_script_continues(base_url, tmp_path, client):
    """History rewritten by compaction carries no tool ids: continue from the server-side counter."""
    script(base_url, tmp_path, n=5)
    msgs = [{"role": "user", "content": "Query the wafers."}]
    for _ in range(2):  # issue steps 0 and 1
        tu = client.messages.create(model="m", max_tokens=10, tools=TOOLS, messages=msgs).content[0]
        msgs += [{"role": "assistant", "content": [tu.model_dump(exclude_none=True)]},
                 {"role": "user", "content": [{"type": "tool_result", "tool_use_id": tu.id, "content": "x"}]}]
    resp = client.messages.create(model="m", max_tokens=10, tools=TOOLS, messages=[
        {"role": "user", "content": "This session is being continued from a previous conversation. <summary>.</summary>"}])
    assert resp.content[0].input == script_step(20261123, "small", 2)
