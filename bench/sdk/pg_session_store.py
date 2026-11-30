"""PostgreSQL SessionStore for the Claude Agent SDK: one transcript entry per row (jsonb).

Implements the SessionStore protocol of claude-agent-sdk 0.2.187:
append / load (required), list_sessions / delete / list_subkeys (optional).
list_session_summaries is not implemented (optional; the SDK falls back to load()).

Dedup: entries with a `uuid` are idempotent per (project_key, session_id, subpath, uuid);
entries without one are always appended. Order is the insertion order (bigserial id).
Every append() call is timed and sized into `self.appends` for the benchmark.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any

import orjson
import psycopg

TABLE = "sdk_session_entry"

DDL = """
CREATE TABLE IF NOT EXISTS {table} (
    id          bigserial PRIMARY KEY,
    project_key text        NOT NULL,
    session_id  text        NOT NULL,
    subpath     text        NOT NULL DEFAULT '',
    uuid        text,
    entry       jsonb       NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE UNIQUE INDEX IF NOT EXISTS {table}_uuid_uq
    ON {table} (project_key, session_id, subpath, uuid) WHERE uuid IS NOT NULL;
CREATE INDEX IF NOT EXISTS {table}_key_idx ON {table} (project_key, session_id, subpath, id);
"""

INSERT = """
INSERT INTO {table} (project_key, session_id, subpath, uuid, entry)
VALUES (%s, %s, %s, %s, %s::jsonb)
ON CONFLICT (project_key, session_id, subpath, uuid) WHERE uuid IS NOT NULL DO NOTHING
"""


@dataclass
class AppendStat:
    ts: float
    n_entries: int
    bytes: int           # sum of serialized entry sizes sent in this call
    max_entry_bytes: int
    ms: float
    types: dict[str, int] = field(default_factory=dict)


class PostgresSessionStore:
    def __init__(self, dsn: str, table: str = TABLE) -> None:
        self.dsn = dsn
        self.table = table  # tests use their own table so experiment data stays viewable
        self._conn: psycopg.AsyncConnection | None = None
        self.appends: list[AppendStat] = []

    async def _c(self) -> psycopg.AsyncConnection:
        if self._conn is None or self._conn.closed:
            self._conn = await psycopg.AsyncConnection.connect(self.dsn, autocommit=True)
        return self._conn

    def _insert_sql(self) -> str:
        return INSERT.format(table=self.table)

    async def setup(self) -> None:
        c = await self._c()
        await c.execute(DDL.format(table=self.table))

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()

    # ---------------------------------------------------------------- required

    async def append(self, key: dict[str, Any], entries: list[dict[str, Any]]) -> None:
        if not entries:
            return
        t0 = time.perf_counter()
        sub = key.get("subpath") or ""
        rows, sizes, types = [], [], {}
        for e in entries:
            js = orjson.dumps(e).decode()
            sizes.append(len(js.encode()))
            types[e.get("type", "?")] = types.get(e.get("type", "?"), 0) + 1
            rows.append((key["project_key"], key["session_id"], sub, e.get("uuid"), js))
        c = await self._c()
        async with c.transaction():
            async with c.cursor() as cur:
                await cur.executemany(self._insert_sql(), rows)
        self.appends.append(AppendStat(time.time(), len(entries), sum(sizes), max(sizes),
                                       (time.perf_counter() - t0) * 1000, types))

    async def load(self, key: dict[str, Any]) -> list[dict[str, Any]] | None:
        c = await self._c()
        cur = await c.execute(
            f"SELECT entry FROM {self.table} WHERE project_key=%s AND session_id=%s AND subpath=%s ORDER BY id",
            (key["project_key"], key["session_id"], key.get("subpath") or ""))
        rows = await cur.fetchall()
        return [r[0] for r in rows] if rows else None

    # ---------------------------------------------------------------- optional

    async def list_sessions(self, project_key: str) -> list[dict[str, Any]]:
        c = await self._c()
        cur = await c.execute(
            f"SELECT session_id, (extract(epoch FROM max(created_at)) * 1000)::bigint FROM {self.table} "
            f"WHERE project_key=%s AND subpath='' GROUP BY session_id", (project_key,))
        return [{"session_id": s, "mtime": int(m)} for s, m in await cur.fetchall()]

    async def delete(self, key: dict[str, Any]) -> None:
        c = await self._c()
        if key.get("subpath"):
            await c.execute(f"DELETE FROM {self.table} WHERE project_key=%s AND session_id=%s AND subpath=%s",
                            (key["project_key"], key["session_id"], key["subpath"]))
        else:  # main transcript: cascade to subagent subpaths
            await c.execute(f"DELETE FROM {self.table} WHERE project_key=%s AND session_id=%s",
                            (key["project_key"], key["session_id"]))

    async def list_subkeys(self, key: dict[str, Any]) -> list[str]:
        c = await self._c()
        cur = await c.execute(
            f"SELECT DISTINCT subpath FROM {self.table} WHERE project_key=%s AND session_id=%s AND subpath<>''",
            (key["project_key"], key["session_id"]))
        return [r[0] for r in await cur.fetchall()]
