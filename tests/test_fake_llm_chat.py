"""OpenAI chat-completions wire of the fake LLM: same script as /v1/messages (no server needed)."""

from __future__ import annotations

import orjson

from bench.fake_llm import server as s


def test_chat_to_anthropic_maps_tool_rounds():
    msgs = [{"role": "system", "content": "sys"}, {"role": "user", "content": "go"},
            {"role": "assistant", "content": None, "tool_calls": [
                {"id": "toolu_fb000000_x", "type": "function",
                 "function": {"name": "query_wafer", "arguments": '{"wafer_id": "W1"}'}}]},
            {"role": "tool", "tool_call_id": "toolu_fb000000_x", "content": '{"isError": true}'}]
    out = s.chat_to_anthropic(msgs)
    assert [m["role"] for m in out] == ["user", "assistant", "user"]
    assert out[1]["content"][0] == {"type": "tool_use", "id": "toolu_fb000000_x", "name": "query_wafer",
                                    "input": {"wafer_id": "W1"}}
    assert out[2]["content"][0]["tool_use_id"] == "toolu_fb000000_x" and out[2]["content"][0]["is_error"]
    info = s.analyze(out)
    assert info["last_results_steps"] == [0] and info["last_result_is_error"]


def test_anthropic_to_chat_and_stream():
    msg = s.build_message("m", [{"type": "tool_use", "id": "toolu_fb000003_y", "name": "query_wafer",
                                 "input": {"a": 1}}], "tool_use", 10)
    chat = s.anthropic_to_chat(msg)
    call = chat["choices"][0]["message"]["tool_calls"][0]
    assert chat["choices"][0]["finish_reason"] == "tool_calls" and orjson.loads(call["function"]["arguments"]) == {"a": 1}
    chunks = s.stream_chat(chat, include_usage=True)
    assert chunks[-1] == b"data: [DONE]\n\n"
    assert b'"usage"' in chunks[-2] and b"toolu_fb000003_y" in b"".join(chunks)
