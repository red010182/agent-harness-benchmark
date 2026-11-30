"""deepagents side: build the agent (ChatAnthropic -> fake LLM, tools -> fake MCP) and run once."""

from __future__ import annotations

from typing import Any

from deepagents import create_deep_agent
from langchain_anthropic import ChatAnthropic

from bench.common.config import FAKE_API_KEY, FAKE_LLM_URL, FAKE_MODEL
from bench.common.procs import FAKE_MCP_URL
from bench.da.mcp_tools import FabMCP

PROMPT = "Query the wafers one by one with query_wafer until you are told to stop."


def build_model() -> ChatAnthropic:
    return ChatAnthropic(model=FAKE_MODEL, base_url=FAKE_LLM_URL, api_key=FAKE_API_KEY,
                         default_headers={"x-bench-side": "da"}, max_retries=0, timeout=600)


NO_SNAPSHOT = 10**9  # DeltaChannel snapshot_frequency that never triggers in these runs


def set_snapshot_frequency(agent: Any, freq: int | None) -> Any:
    """Override every DeltaChannel's snapshot_frequency (deepagents default: 50). None = keep default.
    LangGraph still forces a snapshot after DELTA_MAX_SUPERSTEPS_SINCE_SNAPSHOT (5000) supersteps."""
    if freq is not None:
        for ch in agent.channels.values():
            if type(ch).__name__ == "DeltaChannel":
                ch.snapshot_frequency = freq
    return agent


async def run_conversation(thread_id: str, *, checkpointer: Any = None, middleware: tuple = (),
                           backend: Any = None, mcp_url: str = FAKE_MCP_URL,
                           prompt: str = PROMPT, recursion_limit: int = 10_000,
                           snapshot_frequency: int | None = None, resume: bool = False) -> dict[str, Any]:
    async with FabMCP(mcp_url) as fab:
        tools = await fab.langchain_tools()
        agent = set_snapshot_frequency(create_deep_agent(model=build_model(), tools=tools, middleware=middleware,
                                                         backend=backend, checkpointer=checkpointer),
                                       snapshot_frequency)
        config = {"configurable": {"thread_id": thread_id}, "recursion_limit": recursion_limit}
        # resume=True: continue the thread from its last checkpoint (LangGraph's native resume, input None)
        inp = None if resume else {"messages": [{"role": "user", "content": prompt}]}
        return await agent.ainvoke(inp, config=config)


async def load_state(thread_id: str, checkpointer: Any, middleware: tuple = (), backend: Any = None,
                     snapshot_frequency: int | None = None) -> dict[str, Any]:
    """Load a thread's latest state through the graph (replays DeltaChannel writes), as resume would."""
    agent = set_snapshot_frequency(create_deep_agent(model=build_model(), tools=[], middleware=middleware,
                                                     backend=backend, checkpointer=checkpointer), snapshot_frequency)
    snap = await agent.aget_state({"configurable": {"thread_id": thread_id}})
    return snap.values
