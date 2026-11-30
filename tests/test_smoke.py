"""Stage 4 smoke: both harnesses hit the fake LLM and the fake MCP server and finish N=3 tool calls.

Pass criteria come from the fake servers' logs, not from the framework's own result:
the script can reach final_text even when every tool call errored.
"""

from __future__ import annotations

import json

import pytest

from bench.common import procs
from bench.common.config import DEFAULT_SEED, script_step

N = 3


@pytest.fixture(scope="module")
def servers(tmp_path_factory):
    d = tmp_path_factory.mktemp("smoke")
    with procs.fake_servers(d):
        yield d


def check_logs(side: str, n: int, distribution: str = "small", seed: int = DEFAULT_SEED) -> list[dict]:
    llm = procs.llm_log()
    mcp = procs.mcp_log()
    assert {r["side"] for r in llm} == {side}, llm
    kinds = [r["kind"] for r in llm]
    assert kinds == ["tool_use"] * n + ["final_text"], kinds
    calls = [r for r in mcp if r["tool"] == "query_wafer"]
    expected = [script_step(seed, distribution, i) for i in range(n)]
    assert [{"wafer_id": c["wafer_id"], "size_class": c["size_class"]} for c in calls] == expected
    for i, r in enumerate(llm[1:]):
        assert r["last_result_is_error"] is False, r
        # tool_result content is JSON-encoded in the request, so it is at least the raw payload size
        assert r["last_result_bytes"] >= calls[i]["bytes"], (r, calls[i])
    return llm


async def test_sdk_smoke(servers, tmp_path):
    from bench.sdk.agent import new_run, run_conversation
    procs.start_run("smoke_sdk", N, "small", DEFAULT_SEED, servers)
    run = await run_conversation(new_run(tmp_path))
    assert run.result is not None and not run.result.is_error, (run.result, run.stderr[-20:])
    llm = check_logs("sdk", N)
    assert all(r["stream"] for r in llm)


async def test_da_smoke(servers):
    from bench.da.agent import run_conversation
    procs.start_run("smoke_da", N, "small", DEFAULT_SEED, servers)
    out = await run_conversation("smoke-da")
    tool_msgs = [m for m in out["messages"] if m.type == "tool"]
    assert len(tool_msgs) == N and all(m.status != "error" for m in tool_msgs)
    check_logs("da", N)


# seed 356 gives steps tiny, medium, large, huge under the realistic distribution
SIZES_SEED = 356


async def test_sdk_large_results_behavior(servers, tmp_path):
    """With SDK option A (MAX_MCP_OUTPUT_TOKENS raised, maxResultSizeChars=500k), Claude Code keeps
    results up to 500k chars inline, saves larger ones to tool-results/*.json (content blocks; a preview
    and the absolute path stay in the conversation), and refuses MCP responses over 16MB with an
    is_error tool_result."""
    from bench.sdk.agent import new_run, run_conversation
    procs.start_run("sizes_sdk", 4, "realistic", SIZES_SEED, servers)
    run = await run_conversation(new_run(tmp_path))
    llm = procs.llm_log()
    assert [r["kind"] for r in llm] == ["tool_use"] * 4 + ["final_text"]
    assert [r["last_result_is_error"] for r in llm[1:]] == [False, False, False, True]  # huge rejected
    assert llm[2]["last_result_bytes"] < 4000 and llm[3]["last_result_bytes"] < 4000  # medium, large -> path
    assert llm[1]["last_result_bytes"] >= procs.mcp_log()[0]["bytes"]  # tiny stays inline
    saved = sorted(len("".join(b["text"] for b in json.loads(p.read_text())).encode())
                   for p in run.config_dir.rglob("tool-results/*") if p.is_file())
    mcp_bytes = [c["bytes"] for c in procs.mcp_log()]
    assert saved == sorted(mcp_bytes[1:3])  # medium and large saved whole
    assert run.result.subtype == "success"  # the framework still reports success


async def test_da_large_results_behavior(servers):
    """deepagents default eviction (20k tokens) moves medium/large/huge into the `files` state channel."""
    from bench.da.agent import run_conversation
    procs.start_run("sizes_da", 4, "realistic", SIZES_SEED, servers)
    out = await run_conversation("sizes-da")
    tool_msgs = [m for m in out["messages"] if m.type == "tool"]
    assert [len(str(m.content)) < 4000 for m in tool_msgs] == [False, True, True, True]
    assert len(out["files"]) == 3
    assert all(r["last_result_is_error"] is False for r in procs.llm_log()[1:])
