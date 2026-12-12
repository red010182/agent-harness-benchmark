"""DAT-step: deepagents' graph, relabelled for the temporalio-langgraph plugin (worker side only).

create_deep_agent() returns a compiled graph; its .builder is the StateGraph the plugin needs. Every node
gets execute_in="activity" plus the shared activity options, and three changes:
  * async only: the plugin runs a node's sync `func` when it has one, and the MCP tools are async-only
    (`StructuredTool does not support sync invocation`), so `func` is dropped and `afunc` runs;
  * non-retryable errors: an exception from a node becomes ApplicationError(non_retryable=True), so Temporal
    retries only a lost worker or a timeout (PLAN.md phase 7);
  * heartbeats: a node sends one every HEARTBEAT_EVERY_S, so a killed worker is noticed after HEARTBEAT_S
    instead of start_to_close_timeout.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
from typing import Any, Callable

from langgraph.errors import GraphBubbleUp
from temporalio import activity
from temporalio.exceptions import ApplicationError

from bench.dat.common import ACTIVITY_OPTS, HEARTBEAT_EVERY_S


@contextlib.asynccontextmanager
async def heartbeating():
    """Heartbeat in the background while the body runs (no-op outside an activity)."""
    if not activity.in_activity():
        yield
        return

    async def beat() -> None:
        while True:
            activity.heartbeat()
            await asyncio.sleep(HEARTBEAT_EVERY_S)

    t = asyncio.create_task(beat())
    try:
        yield
    finally:
        t.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await t


def non_retryable(e: BaseException) -> ApplicationError:
    return ApplicationError(f"{type(e).__name__}: {str(e)[:2000]}", type=type(e).__name__, non_retryable=True)


def with_ids(out: Any) -> Any:
    """Give a returned ToolMessage without an id a fixed one. A message without an id gets a random id in
    workflow code, and a different one after a replay (plugin README, "Interrupts and message ids")."""
    from langchain_core.messages import ToolMessage
    msgs = out.get("messages") if isinstance(out, dict) else out if isinstance(out, list) else None
    for m in msgs or []:
        if isinstance(m, ToolMessage) and not m.id:
            m.id = f"tool-{m.tool_call_id}"
    return out


def guarded(afunc: Callable[..., Any]) -> Callable[..., Any]:
    """Heartbeat around an async node function; its errors become non-retryable. GraphBubbleUp (interrupts,
    Command(graph=PARENT)) passes through: the plugin turns it into LangGraph control flow."""

    @functools.wraps(afunc)  # keeps the signature: RunnableCallable injects config/runtime by parameter name
    async def node(*args: Any, **kwargs: Any) -> Any:
        async with heartbeating():
            try:
                return with_ids(await afunc(*args, **kwargs))
            except (GraphBubbleUp, ApplicationError):
                raise
            except Exception as e:
                raise non_retryable(e) from e

    return node


def as_async(func: Callable[..., Any]) -> Callable[..., Any]:
    """A sync node function (the middleware hooks) as a coroutine function with the same signature."""

    @functools.wraps(func)
    async def afunc(*args: Any, **kwargs: Any) -> Any:
        return func(*args, **kwargs)

    return afunc


def for_temporal(builder: Any) -> Any:
    """Label every node of a deepagents StateGraph as an activity (in place); returns the builder."""
    for name, spec in builder.nodes.items():
        r = spec.runnable
        afunc = getattr(r, "afunc", None) or as_async(r.func)
        r.afunc = guarded(afunc)
        r.func = None
        spec.metadata = {**(spec.metadata or {}), "execute_in": "activity", **ACTIVITY_OPTS}
    return builder


def build_model(side: str = "dat-step") -> Any:
    """DA's model (bench.da.agent.build_model), tagged with this side for the fake LLM's log."""
    from langchain_anthropic import ChatAnthropic

    from bench.common.config import FAKE_API_KEY, FAKE_LLM_URL, FAKE_MODEL
    return ChatAnthropic(model=FAKE_MODEL, base_url=FAKE_LLM_URL, api_key=FAKE_API_KEY,
                         default_headers={"x-bench-side": side}, max_retries=0, timeout=600)


def build_builder(tools: list[Any]) -> Any:
    """deepagents' graph built as DA builds it (bench.da.agent), as a plugin-ready StateGraph."""
    from deepagents import create_deep_agent
    return for_temporal(create_deep_agent(model=build_model(), tools=tools).builder)
