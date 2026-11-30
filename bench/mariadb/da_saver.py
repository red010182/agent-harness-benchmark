"""LangGraph checkpoint saver on MariaDB, for deepagents (DA). Written for this benchmark (2026-11-27):
LangGraph ships official savers only for PostgreSQL and SQLite.

Semantics follow langgraph's reference InMemorySaver (langgraph-checkpoint 4.3.2), which the
PostgresSaver also implements: a checkpoint row without channel values, one blob per
(channel, version) that a checkpoint introduced, and per-task pending writes. DeltaChannel works
through BaseCheckpointSaver's default `aget_delta_channel_history` (walks parent checkpoints with
`aget_tuple`); its periodic `_DeltaSnapshot` values are stored as ordinary blobs.

Same layout as PostgresSaver: checkpoints / checkpoint_blobs / checkpoint_writes, values serialized
with the saver's serde (`dumps_typed`), stored in LONGBLOB columns.

Write cadence (decision 2026-11-26, same on all three harnesses): one transaction per agent step.
put/put_writes are serialized immediately and buffered; the buffer is committed when a step's tool
writes arrive (task_path `~__pregel_push`), and by `aflush()` at the end of a run. Reads flush first.
A value above the server's max_allowed_packet (64 MiB) makes the flush fail; the error is raised.
"""

from __future__ import annotations

import asyncio
import random
import time
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, field
from typing import Any

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import (
    WRITES_IDX_MAP,
    BaseCheckpointSaver,
    ChannelVersions,
    Checkpoint,
    CheckpointMetadata,
    CheckpointTuple,
    get_checkpoint_id,
    get_checkpoint_metadata,
)

from bench.mariadb import conn

DDL = [
    """CREATE TABLE IF NOT EXISTS checkpoints (
        thread_id VARCHAR(191) NOT NULL, checkpoint_ns VARCHAR(191) NOT NULL DEFAULT '',
        checkpoint_id VARCHAR(64) NOT NULL, parent_checkpoint_id VARCHAR(64) NULL,
        type VARCHAR(32) NOT NULL, checkpoint LONGBLOB NOT NULL,
        metadata_type VARCHAR(32) NOT NULL, metadata LONGBLOB NOT NULL,
        PRIMARY KEY (thread_id, checkpoint_ns, checkpoint_id)) ENGINE=InnoDB""",
    """CREATE TABLE IF NOT EXISTS checkpoint_blobs (
        thread_id VARCHAR(191) NOT NULL, checkpoint_ns VARCHAR(191) NOT NULL DEFAULT '',
        channel VARCHAR(191) NOT NULL, version VARCHAR(64) NOT NULL,
        type VARCHAR(32) NOT NULL, blob_data LONGBLOB NULL,
        PRIMARY KEY (thread_id, checkpoint_ns, channel, version)) ENGINE=InnoDB""",
    """CREATE TABLE IF NOT EXISTS checkpoint_writes (
        thread_id VARCHAR(191) NOT NULL, checkpoint_ns VARCHAR(191) NOT NULL DEFAULT '',
        checkpoint_id VARCHAR(64) NOT NULL, task_id VARCHAR(191) NOT NULL, idx INT NOT NULL,
        channel VARCHAR(191) NOT NULL, type VARCHAR(32) NULL, blob_data LONGBLOB NULL,
        task_path VARCHAR(512) NOT NULL DEFAULT '',
        PRIMARY KEY (thread_id, checkpoint_ns, checkpoint_id, task_id, idx)) ENGINE=InnoDB""",
]

INS_CHECKPOINT = ("INSERT INTO checkpoints VALUES (%s,%s,%s,%s,%s,%s,%s,%s) "
                  "ON DUPLICATE KEY UPDATE checkpoint=VALUES(checkpoint), metadata=VALUES(metadata)")
INS_BLOB = "INSERT IGNORE INTO checkpoint_blobs VALUES (%s,%s,%s,%s,%s,%s)"
INS_WRITE_IGNORE = "INSERT IGNORE INTO checkpoint_writes VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)"
INS_WRITE_UPSERT = ("INSERT INTO checkpoint_writes VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) "
                    "ON DUPLICATE KEY UPDATE channel=VALUES(channel), type=VALUES(type), blob_data=VALUES(blob_data)")


@dataclass
class FlushStat:
    ts: float
    n_rows: int
    bytes: int            # serialized value bytes sent (blobs + checkpoint + metadata)
    max_value_bytes: int
    ms: float
    types: dict[str, int] = field(default_factory=dict)


class MariaDBSaver(BaseCheckpointSaver[str]):
    def __init__(self, database: str | None = None) -> None:
        super().__init__()
        self.database = database or conn.DATABASE
        self._conn = conn.connect(self.database, autocommit=False)
        self._lock = asyncio.Lock()
        self._pending: list[tuple[int, str, tuple]] = []  # (seq, sql, args)
        self._seq = 0
        self.flushes: list[FlushStat] = []

    # ---------------------------------------------------------------- lifecycle

    def setup(self) -> None:
        with self._conn.cursor() as cur:
            for d in DDL:
                cur.execute(d)
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()

    async def __aenter__(self) -> MariaDBSaver:
        await asyncio.to_thread(self.setup)
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.aflush()
        self.close()

    # ---------------------------------------------------------------- writes (buffered)

    async def aput(self, config: RunnableConfig, checkpoint: Checkpoint, metadata: CheckpointMetadata,
                   new_versions: ChannelVersions) -> RunnableConfig:
        c = checkpoint.copy()
        values: dict[str, Any] = c.pop("channel_values")  # type: ignore[misc]
        tid = config["configurable"]["thread_id"]
        ns = config["configurable"].get("checkpoint_ns", "")
        for ch, ver in new_versions.items():
            if ch in values:
                typ, data = self.serde.dumps_typed(values[ch])
            else:
                typ, data = "empty", None
            self._add(INS_BLOB, (tid, ns, ch, str(ver), typ, data))
        ctyp, cdata = self.serde.dumps_typed(c)
        mtyp, mdata = self.serde.dumps_typed(get_checkpoint_metadata(config, metadata))
        self._add(INS_CHECKPOINT, (tid, ns, checkpoint["id"], config["configurable"].get("checkpoint_id"),
                                   ctyp, cdata, mtyp, mdata))
        return {"configurable": {"thread_id": tid, "checkpoint_ns": ns, "checkpoint_id": checkpoint["id"]}}

    async def aput_writes(self, config: RunnableConfig, writes: Sequence[tuple[str, Any]], task_id: str,
                          task_path: str = "") -> None:
        tid = config["configurable"]["thread_id"]
        ns = config["configurable"].get("checkpoint_ns", "")
        cid = config["configurable"]["checkpoint_id"]
        upsert = all(ch in WRITES_IDX_MAP for ch, _ in writes)
        for idx, (ch, v) in enumerate(writes):
            typ, data = self.serde.dumps_typed(v)
            self._add(INS_WRITE_UPSERT if upsert else INS_WRITE_IGNORE,
                      (tid, ns, cid, task_id, WRITES_IDX_MAP.get(ch, idx), ch, typ, data, task_path))
        if task_path.startswith("~__pregel_push"):  # the step's tool result: step boundary
            # commit exactly what was queued up to this write; with LangGraph's default async
            # durability the next step's rows may be queued while this commit runs
            await self.aflush(upto=self._seq)

    def _add(self, sql: str, args: tuple) -> None:
        self._seq += 1
        self._pending.append((self._seq, sql, args))

    def _flush_sync(self, rows: list[tuple[int, str, tuple]]) -> FlushStat:
        sizes, types = [], {}
        for _seq, sql, args in rows:
            n = sum(len(a) for a in args if isinstance(a, (bytes, bytearray)))
            sizes.append(n)
            key = sql.split()[2] if sql.startswith("INSERT INTO") else sql.split()[3]
            types[key] = types.get(key, 0) + 1
        t0 = time.perf_counter()
        try:
            with self._conn.cursor() as cur:
                # consecutive rows with the same statement go out as one executemany (PyMySQL turns
                # it into a multi-row INSERT), as the SDK store and the DSH mirror do
                i = 0
                while i < len(rows):
                    j = i
                    while j < len(rows) and rows[j][1] == rows[i][1]:
                        j += 1
                    cur.executemany(rows[i][1], [r[2] for r in rows[i:j]])
                    i = j
            self._conn.commit()
        except Exception as e:
            try:
                self._conn.rollback()
            except Exception:
                pass
            raise RuntimeError(f"commit #{len(self.flushes) + 1} failed: {len(rows)} rows, {sum(sizes)} bytes, "
                               f"largest value {max(sizes, default=0)} bytes: {e!r}") from e
        return FlushStat(time.time(), len(rows), sum(sizes), max(sizes, default=0),
                         (time.perf_counter() - t0) * 1000, types)

    async def aflush(self, upto: int | None = None) -> None:
        """Commit queued rows (those with seq <= upto, or all) in one transaction."""
        async with self._lock:
            rows = [r for r in self._pending if upto is None or r[0] <= upto]
            if not rows:
                return
            self._pending = self._pending[len(rows):]
            self.flushes.append(await asyncio.to_thread(self._flush_sync, rows))

    # ---------------------------------------------------------------- reads

    def _tuple_sync(self, config: RunnableConfig) -> CheckpointTuple | None:
        tid = config["configurable"]["thread_id"]
        ns = config["configurable"].get("checkpoint_ns", "")
        cid = get_checkpoint_id(config)
        with self._conn.cursor() as cur:
            if cid:
                cur.execute("SELECT checkpoint_id, parent_checkpoint_id, type, checkpoint, metadata_type, metadata "
                            "FROM checkpoints WHERE thread_id=%s AND checkpoint_ns=%s AND checkpoint_id=%s",
                            (tid, ns, cid))
            else:
                cur.execute("SELECT checkpoint_id, parent_checkpoint_id, type, checkpoint, metadata_type, metadata "
                            "FROM checkpoints WHERE thread_id=%s AND checkpoint_ns=%s "
                            "ORDER BY checkpoint_id DESC LIMIT 1", (tid, ns))
            row = cur.fetchone()
            if row is None:
                self._conn.commit()
                return None
            cid, parent, ctyp, cdata, mtyp, mdata = row
            ckpt: Checkpoint = self.serde.loads_typed((ctyp, cdata))
            values: dict[str, Any] = {}
            versions = ckpt.get("channel_versions") or {}
            if versions:
                cur.execute("SELECT channel, version, type, blob_data FROM checkpoint_blobs "
                            "WHERE thread_id=%s AND checkpoint_ns=%s AND (channel, version) IN ("
                            + ",".join(["(%s,%s)"] * len(versions)) + ")",
                            (tid, ns, *[x for ch, v in versions.items() for x in (ch, str(v))]))
                for ch, _v, typ, data in cur.fetchall():
                    if typ != "empty":
                        values[ch] = self.serde.loads_typed((typ, data))
            cur.execute("SELECT task_id, channel, type, blob_data, task_path, idx FROM checkpoint_writes "
                        "WHERE thread_id=%s AND checkpoint_ns=%s AND checkpoint_id=%s", (tid, ns, cid))
            from langgraph.checkpoint.base import writes_sort_key
            writes = sorted(cur.fetchall(), key=lambda w: writes_sort_key(w[4], w[0], w[5]))
            self._conn.commit()  # end the read snapshot
        return CheckpointTuple(
            config={"configurable": {"thread_id": tid, "checkpoint_ns": ns, "checkpoint_id": cid}},
            checkpoint={**ckpt, "channel_values": values},
            metadata=self.serde.loads_typed((mtyp, mdata)),
            pending_writes=[(t, ch, self.serde.loads_typed((typ, data))) for t, ch, typ, data, _p, _i in writes],
            parent_config=({"configurable": {"thread_id": tid, "checkpoint_ns": ns, "checkpoint_id": parent}}
                           if parent else None),
        )

    async def aget_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        await self.aflush()
        async with self._lock:
            return await asyncio.to_thread(self._tuple_sync, config)

    async def alist(self, config: RunnableConfig | None, *, filter: dict[str, Any] | None = None,
                    before: RunnableConfig | None = None, limit: int | None = None) -> AsyncIterator[CheckpointTuple]:
        await self.aflush()
        if config is None:
            return
        tid = config["configurable"]["thread_id"]
        ns = config["configurable"].get("checkpoint_ns", "")

        def ids() -> list[str]:
            with self._conn.cursor() as cur:
                sql = "SELECT checkpoint_id FROM checkpoints WHERE thread_id=%s AND checkpoint_ns=%s"
                args: list[Any] = [tid, ns]
                if before is not None and get_checkpoint_id(before):
                    sql += " AND checkpoint_id < %s"
                    args.append(get_checkpoint_id(before))
                sql += " ORDER BY checkpoint_id DESC" + (f" LIMIT {int(limit)}" if limit else "")
                cur.execute(sql, args)
                out = [r[0] for r in cur.fetchall()]
            self._conn.commit()
            return out

        async with self._lock:
            found = await asyncio.to_thread(ids)
        for cid in found:
            tup = await self.aget_tuple({"configurable": {"thread_id": tid, "checkpoint_ns": ns, "checkpoint_id": cid}})
            if tup is None:
                continue
            if filter and not all(tup.metadata.get(k) == v for k, v in filter.items()):
                continue
            yield tup

    async def adelete_thread(self, thread_id: str) -> None:
        await self.aflush()

        def run() -> None:
            with self._conn.cursor() as cur:
                for t in ("checkpoints", "checkpoint_blobs", "checkpoint_writes"):
                    cur.execute(f"DELETE FROM {t} WHERE thread_id=%s", (thread_id,))
            self._conn.commit()

        async with self._lock:
            await asyncio.to_thread(run)

    def get_next_version(self, current: str | None, channel: None) -> str:
        if current is None:
            current_v = 0
        elif isinstance(current, int):
            current_v = current
        else:
            current_v = int(current.split(".")[0])
        return f"{current_v + 1:032}.{random.random():016}"
