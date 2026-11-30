"""Claude Agent SDK SessionStore on MariaDB, one transcript entry per row (JSON), committed per step.

Port of bench.sdk.pg_session_store.PostgresSessionStore + bench.sdk.step_store.StepPgStore
(decisions 2026-11-26/27): same tables, same step boundary (the `user` entry carrying a step's
tool_result), full tool results from the PostToolUse hook into sdk_tool_result in the same
transaction. Implements append / load (required) and list_sessions / delete / list_subkeys.

MariaDB's JSON type is LONGTEXT with a JSON_VALID check: entries are stored as the exact text the
SDK serialized, so key order survives a round trip (PostgreSQL's jsonb reorders keys).
uuid dedup: UNIQUE (project_key, session_id, subpath, uuid); NULL uuids never collide.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any

import orjson

from bench.mariadb import conn
from bench.sdk.pg_session_store import AppendStat

ENTRY_TABLE = "sdk_session_entry"
RESULT_TABLE = "sdk_tool_result"

DDL = [
    """CREATE TABLE IF NOT EXISTS {entries} (
        id BIGINT AUTO_INCREMENT PRIMARY KEY,
        project_key VARCHAR(255) NOT NULL, session_id VARCHAR(64) NOT NULL,
        subpath VARCHAR(255) NOT NULL DEFAULT '', uuid VARCHAR(64) NULL,
        entry JSON NOT NULL, created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
        UNIQUE KEY uq_uuid (project_key, session_id, subpath, uuid),
        KEY k_session (project_key, session_id, subpath, id)) ENGINE=InnoDB""",
    """CREATE TABLE IF NOT EXISTS {results} (
        id BIGINT AUTO_INCREMENT PRIMARY KEY,
        session_id VARCHAR(64) NOT NULL, tool_use_id VARCHAR(128) NOT NULL UNIQUE,
        tool_name VARCHAR(255) NOT NULL, content JSON NOT NULL,
        created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)) ENGINE=InnoDB""",
]
SDK_BUFFER = 64 << 20


def _tool_result_ids(entry: dict[str, Any]) -> set[str]:
    if entry.get("type") != "user":
        return set()
    content = (entry.get("message") or {}).get("content")
    if not isinstance(content, list):
        return set()
    return {b.get("tool_use_id") for b in content if isinstance(b, dict) and b.get("type") == "tool_result"}


class MariaDBStepStore:
    def __init__(self, database: str | None = None, entry_table: str = ENTRY_TABLE,
                 result_table: str = RESULT_TABLE) -> None:
        self.database = database or conn.DATABASE
        self.entries, self.results = entry_table, result_table
        self._conn = conn.connect(self.database, autocommit=False)
        self._lock = asyncio.Lock()
        self._entries: list[tuple[dict[str, Any], dict[str, Any]]] = []
        self._results: list[tuple[str, str, str, Any]] = []
        self.appends: list[AppendStat] = []

    async def _run(self, fn, *a):
        async with self._lock:
            return await asyncio.to_thread(fn, *a)

    async def setup(self) -> None:
        def run():
            with self._conn.cursor() as cur:
                for d in DDL:
                    cur.execute(d.format(entries=self.entries, results=self.results))
            self._conn.commit()
        await self._run(run)

    async def close(self) -> None:
        self._conn.close()

    # ---------------------------------------------------------------- SessionStore

    async def append(self, key: dict[str, Any], entries: list[dict[str, Any]]) -> None:
        for e in entries:
            self._entries.append((key, e))
            ids = _tool_result_ids(e)
            if ids:  # this step's tool_result entry: step boundary
                await self.commit(ids)

    def _select(self, sql: str, args: tuple) -> list[tuple]:
        with self._conn.cursor() as cur:
            cur.execute(sql, args)
            rows = list(cur.fetchall())
        self._conn.commit()
        return rows

    async def load(self, key: dict[str, Any]) -> list[dict[str, Any]] | None:
        await self.commit()
        rows = await self._run(self._select, f"SELECT entry FROM {self.entries} WHERE project_key=%s AND "
                               "session_id=%s AND subpath=%s ORDER BY id",
                               (key["project_key"], key["session_id"], key.get("subpath") or ""))
        return [orjson.loads(r[0]) for r in rows] if rows else None

    async def list_sessions(self, project_key: str) -> list[dict[str, Any]]:
        await self.commit()
        rows = await self._run(self._select, f"SELECT session_id, CAST(UNIX_TIMESTAMP(MAX(created_at))*1000 AS SIGNED) "
                               f"FROM {self.entries} WHERE project_key=%s AND subpath='' GROUP BY session_id",
                               (project_key,))
        return [{"session_id": s, "mtime": int(m)} for s, m in rows]

    async def delete(self, key: dict[str, Any]) -> None:
        await self.commit()

        def run():
            with self._conn.cursor() as cur:
                if key.get("subpath"):
                    cur.execute(f"DELETE FROM {self.entries} WHERE project_key=%s AND session_id=%s AND subpath=%s",
                                (key["project_key"], key["session_id"], key["subpath"]))
                else:
                    cur.execute(f"DELETE FROM {self.entries} WHERE project_key=%s AND session_id=%s",
                                (key["project_key"], key["session_id"]))
            self._conn.commit()
        await self._run(run)

    async def list_subkeys(self, key: dict[str, Any]) -> list[str]:
        await self.commit()
        rows = await self._run(self._select, f"SELECT DISTINCT subpath FROM {self.entries} WHERE project_key=%s "
                               "AND session_id=%s AND subpath<>''", (key["project_key"], key["session_id"]))
        return [r[0] for r in rows]

    # ---------------------------------------------------------------- hook + commit

    async def post_tool_use_hook(self, inp: dict[str, Any], tool_use_id: str | None, _ctx: Any) -> dict:
        self._results.append((inp.get("session_id") or "", inp.get("tool_use_id") or tool_use_id or "",
                              inp.get("tool_name") or "", inp.get("tool_response")))
        return {}

    async def commit(self, result_ids: set[str] | None = None) -> None:
        if result_ids is None:
            results, self._results = self._results, []
        else:
            results = [r for r in self._results if r[1] in result_ids]
            self._results = [r for r in self._results if r[1] not in result_ids]
        if not self._entries and not results:
            return
        entries, self._entries = self._entries, []
        rows, rrows, sizes, types = [], [], [], {}
        for key, e in entries:
            js = orjson.dumps(e).decode()
            sizes.append(len(js.encode()))
            types[e.get("type", "?")] = types.get(e.get("type", "?"), 0) + 1
            rows.append((key["project_key"], key["session_id"], key.get("subpath") or "", e.get("uuid"), js))
        for sid, tid, name, content in results:
            js = orjson.dumps(content).decode()
            sizes.append(len(js.encode()))
            types["tool_result(full)"] = types.get("tool_result(full)", 0) + 1
            rrows.append((sid, tid, name, js))

        def run():
            t0 = time.perf_counter()
            try:
                with self._conn.cursor() as cur:
                    if rows:
                        cur.executemany(f"INSERT IGNORE INTO {self.entries} (project_key, session_id, subpath, uuid, "
                                        "entry) VALUES (%s,%s,%s,%s,%s)", rows)
                    if rrows:
                        cur.executemany(f"INSERT IGNORE INTO {self.results} (session_id, tool_use_id, tool_name, "
                                        "content) VALUES (%s,%s,%s,%s)", rrows)
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
            return (time.perf_counter() - t0) * 1000
        ms = await self._run(run)
        self.appends.append(AppendStat(time.time(), len(entries) + len(results), sum(sizes), max(sizes), ms, types))

    async def _load_by_session(self, session_id: str) -> int:
        rows = await self._run(self._select, f"SELECT entry FROM {self.entries} WHERE session_id=%s ORDER BY id",
                               (session_id,))
        return len(rows)


def step_options(store: MariaDBStepStore) -> dict[str, Any]:
    from claude_agent_sdk import HookMatcher
    return {"session_store": store, "session_store_flush": "eager", "max_buffer_size": SDK_BUFFER,
            "hooks": {"PostToolUse": [HookMatcher(matcher=None, hooks=[store.post_tool_use_hook])]}}
