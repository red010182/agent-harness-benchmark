"""DAT workflows: one long-lived workflow per conversation (workflow id = thread id), one Update per user turn.

A turn's state survives between turns inside the workflow (DAT-step: InMemorySaver rebuilt by replaying
the history; DAT-run: the MariaDB checkpointer of the turn activity), so a "restore" is a new worker
process that picks the workflow up, as a resumed DA process picks up its thread.
"""

from __future__ import annotations

import asyncio
from typing import Any

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from langchain_core.messages import HumanMessage
    from langgraph.checkpoint.memory import InMemorySaver

    from bench.dat.common import ACTIVITY_OPTS, GRAPH_NAME, RECURSION_LIMIT


def final_text(messages: list[Any]) -> str:
    last = messages[-1]
    c = last.content
    return c if isinstance(c, str) else "".join(b.get("text", "") for b in c if isinstance(b, dict))


class _Conversation:
    """Turns run one at a time; the workflow ends after `close` once no turn is running. Temporal wants
    @workflow.run and the signal declared on each workflow class, so the subclasses repeat them."""

    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.closed = False
        self.turns = 0

    async def wait_closed(self) -> int:
        await workflow.wait_condition(lambda: self.closed and workflow.all_handlers_finished())
        return self.turns


@workflow.defn
class DatStepWorkflow(_Conversation):
    def __init__(self) -> None:
        super().__init__()
        from temporalio.langgraph import graph
        self.agent = graph(GRAPH_NAME).compile(checkpointer=InMemorySaver())

    @workflow.run
    async def run(self) -> int:
        return await self.wait_closed()

    @workflow.signal
    def close(self) -> None:
        self.closed = True

    @workflow.update
    async def turn(self, prompt: str | None) -> str:
        """prompt=None continues the thread from its last checkpoint (LangGraph's resume, input None)."""
        async with self.lock:
            t = self.turns
            self.turns += 1
            inp = None if prompt is None else {
                "messages": [HumanMessage(content=prompt, id=f"{workflow.info().workflow_id}-turn{t}")]}
            out = await self.agent.ainvoke(inp, config={"configurable": {"thread_id": workflow.info().workflow_id},
                                                        "recursion_limit": RECURSION_LIMIT})
            return final_text(out["messages"])


@workflow.defn
class DatRunWorkflow(_Conversation):
    def __init__(self) -> None:
        super().__init__()

    @workflow.run
    async def run(self) -> int:
        return await self.wait_closed()

    @workflow.signal
    def close(self) -> None:
        self.closed = True

    @workflow.update
    async def turn(self, prompt: str | None) -> str:
        async with self.lock:
            t = self.turns
            self.turns += 1
            return await workflow.execute_activity(
                "dat_run.turn", {"thread_id": workflow.info().workflow_id, "turn": t, "prompt": prompt},
                result_type=str, **ACTIVITY_OPTS)
