"""AsyncPostgresSaver that writes to PostgreSQL once per agent step (user decision 2026-11-26).

All three harnesses write the DB on the same cadence: once per agent step (one model response plus
the tool calls it made), and once more at the end of the run. For LangGraph a step is the model
node's writes + checkpoint, then the tool push-task's writes; the step ends when the tool's writes
arrive (task_path starting with `~__pregel_push`; one tool call per step in this benchmark). The
checkpoint taken after the tools goes into the next step's transaction. Triggering on the tool
writes, not on the next checkpoint, matters: with LangGraph's default async durability the next
checkpoint can be issued before the tool writes, which merged two steps into one flush.

How: the official saver's statements are captured (SQL + already-serialized parameters, deep-copied
at call time) instead of executed, and replayed in one transaction at the step boundary. Table
layout, serialization and DeltaChannel behaviour are exactly the official saver's. Reads flush first,
so the saver always reads its own writes.
"""

from __future__ import annotations

import contextvars
import copy
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Sequence

import orjson
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg.types.json import Jsonb

_CAPTURE: contextvars.ContextVar[bool] = contextvars.ContextVar("step_saver_capture", default=False)


@dataclass
class FlushStat:
    ts: float
    n_statements: int
    ms: float
    bytes: int = 0       # parameter bytes actually sent (blobs + jsonb text + text fields)
    max_value_bytes: int = 0
    checkpoint_ids: list[str] = field(default_factory=list)
    write_keys: list[tuple[str, str]] = field(default_factory=list)  # (checkpoint_id, task_id)


def _sizes(p: Any) -> list[int]:
    if isinstance(p, (bytes, bytearray, memoryview)):
        return [len(p)]
    if isinstance(p, Jsonb):
        return [len(orjson.dumps(p.obj, default=str))]
    if isinstance(p, str):
        return [len(p.encode())]
    if isinstance(p, (list, tuple)):
        return [n for x in p for n in _sizes(x)]
    return []


def _freeze(p: Any) -> Any:
    if isinstance(p, Jsonb):
        return Jsonb(copy.deepcopy(p.obj))
    if isinstance(p, (list, tuple)):
        return type(p)(_freeze(x) for x in p)
    return p


class _Recorder:
    def __init__(self, sink: list[tuple[str, str, Any]]) -> None:
        self.sink = sink

    async def execute(self, sql: Any, params: Any = None) -> None:
        self.sink.append(("one", sql, _freeze(params)))

    async def executemany(self, sql: Any, params_seq: Any) -> None:
        self.sink.append(("many", sql, [_freeze(p) for p in params_seq]))


class StepBatchedPostgresSaver(AsyncPostgresSaver):
    def __init__(self, *a: Any, **kw: Any) -> None:
        super().__init__(*a, **kw)
        self._pending: list[tuple[str, str, Any]] = []
        self._pending_cids: list[str] = []
        self._pending_writes: list[tuple[str, str]] = []
        self.flushes: list[FlushStat] = []

    @asynccontextmanager
    async def _cursor(self, *, pipeline: bool = False) -> AsyncIterator[Any]:
        if _CAPTURE.get():
            yield _Recorder(self._pending)
            return
        async with super()._cursor(pipeline=pipeline) as cur:
            yield cur

    async def aput(self, config, checkpoint, metadata, new_versions):  # type: ignore[override]
        tok = _CAPTURE.set(True)
        try:
            nxt = await super().aput(config, checkpoint, metadata, new_versions)
        finally:
            _CAPTURE.reset(tok)
        self._pending_cids.append(nxt["configurable"]["checkpoint_id"])
        return nxt

    async def aput_writes(self, config, writes: Sequence[tuple[str, Any]], task_id: str,
                          task_path: str = "") -> None:  # type: ignore[override]
        tok = _CAPTURE.set(True)
        try:
            await super().aput_writes(config, writes, task_id, task_path)
        finally:
            _CAPTURE.reset(tok)
        self._pending_writes.append((config["configurable"]["checkpoint_id"], task_id))
        if task_path.startswith("~__pregel_push"):  # the step's tool result is written: step boundary
            await self.aflush()

    async def aflush(self) -> None:
        """Replay captured statements in one transaction. Call once more after the run."""
        if not self._pending:
            return
        stmts, self._pending = self._pending, []
        sizes = [n for _k, _sql, params in stmts for n in _sizes(params)]
        t0 = time.perf_counter()
        async with self.lock, self.conn.transaction(), self.conn.cursor() as cur:
            for kind, sql, params in stmts:
                if kind == "many":
                    await cur.executemany(sql, params)
                else:
                    await cur.execute(sql, params)
        self.flushes.append(FlushStat(time.time(), len(stmts), (time.perf_counter() - t0) * 1000,
                                      sum(sizes), max(sizes, default=0),
                                      self._pending_cids, self._pending_writes))
        self._pending_cids, self._pending_writes = [], []

    # reads see our own writes
    async def aget_tuple(self, config):  # type: ignore[override]
        await self.aflush()
        return await super().aget_tuple(config)

    async def alist(self, *a: Any, **kw: Any):  # type: ignore[override]
        await self.aflush()
        async for x in super().alist(*a, **kw):
            yield x

    async def aget_delta_channel_history(self, *a: Any, **kw: Any):  # type: ignore[override]
        await self.aflush()
        return await super().aget_delta_channel_history(*a, **kw)
