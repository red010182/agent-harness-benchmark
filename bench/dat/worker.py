"""DAT worker: a Temporal worker for DAT-step or DAT-run, plus the client calls the experiments use.

    python -m bench.dat.worker step|run --mcp-url U --database D     (a worker process, for the crash test)
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
from typing import Any, AsyncIterator

from temporalio import activity
from temporalio.client import Client
from temporalio.worker import Worker

from bench.dat.common import GRAPH_NAME, NAMESPACE, QUEUE_RUN, QUEUE_STEP, TEMPORAL_ADDRESS
from bench.dat.graph import build_model, heartbeating, non_retryable
from bench.dat.workflows import DatRunWorkflow, DatStepWorkflow, final_text

QUEUE = {"step": QUEUE_STEP, "run": QUEUE_RUN}
WORKFLOW = {"step": DatStepWorkflow, "run": DatRunWorkflow}


class RunTurn:
    """DAT-run's one activity: a whole turn of DA (deepagents + MariaDBSaver), heartbeating. A retry (lost
    worker) resumes the thread from its last checkpoint; the turn's HumanMessage id tells whether it got in."""

    def __init__(self, mcp_url: str) -> None:
        self.mcp_url = mcp_url
        self.flushes: list[Any] = []  # MariaDBSaver commits of this worker, for the experiment's write stats

    @activity.defn(name="dat_run.turn")
    async def turn(self, inp: dict[str, Any]) -> str:
        from deepagents import create_deep_agent
        from langchain_core.messages import HumanMessage

        from bench.da.mcp_tools import FabMCP
        from bench.mariadb.da_saver import MariaDBSaver
        async with heartbeating():
            saver = MariaDBSaver()
            saver.setup()
            try:
                async with FabMCP(self.mcp_url) as fab:
                    agent = create_deep_agent(model=build_model("dat-run"), tools=await fab.langchain_tools(),
                                              checkpointer=saver)
                    cfg = {"configurable": {"thread_id": inp["thread_id"]}, "recursion_limit": 10_000}
                    hid = f"{inp['thread_id']}-turn{inp['turn']}"
                    snap = await agent.aget_state(cfg)
                    seen = any(getattr(m, "id", None) == hid for m in snap.values.get("messages", []))
                    print(f"dat_run.turn attempt={activity.info().attempt} thread={inp['thread_id']} turn={inp['turn']} "
                          f"seen={seen} next={snap.next} messages={len(snap.values.get('messages', []))}", flush=True)
                    msgs = snap.values.get("messages", [])
                    if inp["prompt"] is None or seen:
                        # finished before the worker died: the last message is the model's answer. `next` can't
                        # tell: with Send-routed tool calls a checkpoint whose tool call never ran has next=()
                        # (crash smoke test 2026-12-12)
                        if seen and msgs and msgs[-1].type == "ai" and not msgs[-1].tool_calls and not snap.next:
                            return final_text(msgs)
                        arg = None  # LangGraph resume from the last checkpoint, as DA's crash recovery does
                    else:
                        arg = {"messages": [HumanMessage(content=inp["prompt"], id=hid)]}
                    out = await agent.ainvoke(arg, config=cfg)
                    await saver.aflush()
                    return final_text(out["messages"])
            except Exception as e:
                raise non_retryable(e) from e
            finally:
                self.flushes.extend(saver.flushes)
                saver.close()


async def connect() -> Client:
    from temporalio.langgraph import LangGraphPlugin  # noqa: F401  (import check only; plugin goes on the Worker)
    return await Client.connect(TEMPORAL_ADDRESS, namespace=NAMESPACE)


@contextlib.asynccontextmanager
async def serve(kind: str, mcp_url: str, client: Client | None = None) -> AsyncIterator[dict[str, Any]]:
    """Run a worker of `kind` ("step" or "run") until the block exits. Yields {"client", "run_turn"}."""
    client = client or await connect()
    info: dict[str, Any] = {"client": client, "run_turn": None}
    async with contextlib.AsyncExitStack() as stack:
        if kind == "step":
            from temporalio.langgraph import LangGraphPlugin

            from bench.da.mcp_tools import FabMCP
            from bench.dat.common import ACTIVITY_OPTS
            from bench.dat.graph import build_builder
            fab = await stack.enter_async_context(FabMCP(mcp_url))
            plugin = LangGraphPlugin(graphs={GRAPH_NAME: build_builder(await fab.langchain_tools())},
                                     default_activity_options=ACTIVITY_OPTS)
            worker = Worker(client, task_queue=QUEUE_STEP, workflows=[DatStepWorkflow], plugins=[plugin],
                            max_cached_workflows=100)
        else:
            rt = RunTurn(mcp_url)
            info["run_turn"] = rt
            worker = Worker(client, task_queue=QUEUE_RUN, workflows=[DatRunWorkflow], activities=[rt.turn])
        await stack.enter_async_context(worker)
        yield info


async def start(client: Client, kind: str, wid: str):
    """Start (or reuse) the conversation workflow `wid`."""
    from temporalio.common import WorkflowIDConflictPolicy
    return await client.start_workflow(WORKFLOW[kind].run, id=wid, task_queue=QUEUE[kind],
                                       id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING)


async def turn(client: Client, kind: str, wid: str, prompt: str | None) -> str:
    h = client.get_workflow_handle(wid)
    return await h.execute_update(WORKFLOW[kind].turn, prompt)


async def close(client: Client, kind: str, wid: str) -> None:
    h = client.get_workflow_handle(wid)
    await h.signal(WORKFLOW[kind].close)
    await h.result()


async def _main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("kind", choices=["step", "run"])
    ap.add_argument("--mcp-url", required=True)
    ap.add_argument("--database", default=None)
    a = ap.parse_args()
    if a.database:
        from bench.mariadb import conn
        conn.use_database(a.database)
    async with serve(a.kind, a.mcp_url):
        await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(_main())
