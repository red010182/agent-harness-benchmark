"""Gateway request rewriting and usage accounting (pure functions; no network)."""

from __future__ import annotations

from bench.intel import gateway as g


def test_rewrite_openai_forces_model_effort_tokens_and_usage() -> None:
    b = g.rewrite("openai", {"model": "anything", "max_completion_tokens": 99, "thinking": {"type": "disabled"},
                             "stream": True, "messages": []})
    assert b["model"] == "glm-5.3-flash"
    assert b["reasoning_effort"] == "low"
    assert b["max_tokens"] == g.MAX_TOKENS and "max_completion_tokens" not in b
    assert "thinking" not in b
    assert b["stream_options"]["include_usage"] is True


def test_rewrite_anthropic_forces_model_effort_and_drops_thinking() -> None:
    b = g.rewrite("anthropic", {"model": "claude-sonnet-5-5", "max_tokens": 32000,
                                "thinking": {"type": "enabled", "budget_tokens": 10000},
                                "output_config": {"format": {"type": "json"}}, "messages": []})
    assert b["model"] == "glm-5.3-flash"
    assert b["max_tokens"] == g.MAX_TOKENS
    assert "thinking" not in b
    assert b["output_config"] == {"format": {"type": "json"}, "effort": "low"}


def test_usage_anthropic_stream_events() -> None:
    acc = {"in": 0, "out": 0, "cached": 0, "reasoning": 0}
    g.usage_of("anthropic", {"type": "message_start", "message": {"usage": {"input_tokens": 120,
                                                                          "cache_read_input_tokens": 5000,
                                                                          "output_tokens": 1}}}, acc)
    g.usage_of("anthropic", {"type": "message_delta", "usage": {"output_tokens": 77}}, acc)
    assert acc == {"in": 120, "out": 77, "cached": 5000, "reasoning": 0}


def test_usage_openai_final_chunk() -> None:
    acc = {"in": 0, "out": 0, "cached": 0, "reasoning": 0}
    g.usage_of("openai", {"choices": [], "usage": {"prompt_tokens": 900, "completion_tokens": 40,
                                                   "prompt_tokens_details": {"cached_tokens": 600},
                                                   "completion_tokens_details": {"reasoning_tokens": 12}}}, acc)
    assert acc == {"in": 900, "out": 40, "cached": 600, "reasoning": 12}
