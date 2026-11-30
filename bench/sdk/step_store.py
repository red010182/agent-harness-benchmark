"""Claude Agent SDK side, step-cadence persistence (user decisions 2026-11-26):

  * write PostgreSQL once per agent step, like the other two harnesses;
  * every tool result is written to the DB in full. Local disk keeps only the CLI's own log
    (transcript) and cache (tool-results files).

Pieces, all public SDK API:
  - `post_tool_use_hook`, a PostToolUse hook. It receives the full MCP result (`tool_response`)
    before Claude Code shrinks or persists it, and stages it by tool_use_id. Hook input carries
    the full result over the CLI's stdout, so the SDK needs `max_buffer_size` above the largest
    result (64 MiB here).
  - `StepPgStore` (a PostgresSessionStore). `append()` buffers the transcript entries the SDK
    mirrors (flush mode "eager"). The step ends at the `user` entry carrying the tool_result:
    one transaction = the entries up to it + the full results for its tool_use_ids
    (table sdk_tool_result). The CLI writes its transcript a little behind the tool calls, so the
    commit for a step can come slightly after the next step started. The final step and trailing
    entries are committed by `commit()` after the run.
"""

from __future__ import annotations

import time
from typing import Any

import orjson

from bench.sdk.pg_session_store import AppendStat, PostgresSessionStore

RESULT_TABLE = "sdk_tool_result"

RESULT_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
    id          bigserial PRIMARY KEY,
    session_id  text        NOT NULL,
    tool_use_id text        NOT NULL UNIQUE,
    tool_name   text        NOT NULL,
    content     jsonb       NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT clock_timestamp()
);
"""

RESULT_INSERT = """
INSERT INTO {table} (session_id, tool_use_id, tool_name, content) VALUES (%s, %s, %s, %s::jsonb)
ON CONFLICT (tool_use_id) DO NOTHING
"""

SDK_BUFFER = 64 << 20


def _tool_result_ids(entry: dict[str, Any]) -> set[str]:
    if entry.get("type") != "user":
        return set()
    content = (entry.get("message") or {}).get("content")
    if not isinstance(content, list):
        return set()
    return {b.get("tool_use_id") for b in content if isinstance(b, dict) and b.get("type") == "tool_result"}


class StepPgStore(PostgresSessionStore):
    def __init__(self, dsn: str, table: str | None = None, result_table: str = RESULT_TABLE) -> None:
        super().__init__(dsn, **({"table": table} if table else {}))
        self.result_table = result_table
        self._entries: list[tuple[dict[str, Any], dict[str, Any]]] = []   # (key, entry)
        self._results: list[tuple[str, str, str, Any]] = []               # (session, tool_use_id, name, content)
        self.result_rows = 0

    async def setup(self) -> None:
        await super().setup()
        c = await self._c()
        await c.execute(RESULT_DDL.format(table=self.result_table))

    # ---------------------------------------------------------------- SessionStore

    async def append(self, key: dict[str, Any], entries: list[dict[str, Any]]) -> None:
        if not entries:
            return
        for e in entries:
            self._entries.append((key, e))
            ids = _tool_result_ids(e)
            if ids:  # this step's tool_result entry: step boundary
                await self.commit(ids)

    # reads and deletes see buffered writes first
    async def load(self, key: dict[str, Any]) -> list[dict[str, Any]] | None:
        await self.commit()
        return await super().load(key)

    async def list_sessions(self, project_key: str) -> list[dict[str, Any]]:
        await self.commit()
        return await super().list_sessions(project_key)

    async def list_subkeys(self, key: dict[str, Any]) -> list[str]:
        await self.commit()
        return await super().list_subkeys(key)

    async def delete(self, key: dict[str, Any]) -> None:
        await self.commit()
        await super().delete(key)

    async def _load_by_session(self, session_id: str) -> int:
        """Read every transcript entry of a session (what the SDK's resume loads); returns the row count."""
        c = await self._c()
        cur = await c.execute(f"SELECT entry FROM {self.table} WHERE session_id=%s ORDER BY id", (session_id,))
        rows = await cur.fetchall()
        await self.close()
        return len(rows)

    # ---------------------------------------------------------------- hook

    async def post_tool_use_hook(self, inp: dict[str, Any], tool_use_id: str | None, _ctx: Any) -> dict:
        self._results.append((inp.get("session_id") or "", inp.get("tool_use_id") or tool_use_id or "",
                              inp.get("tool_name") or "", inp.get("tool_response")))
        return {}  # committed with the step's tool_result transcript entry

    # ---------------------------------------------------------------- commit

    async def commit(self, result_ids: set[str] | None = None) -> None:
        """One transaction: buffered transcript entries + the full tool results of `result_ids`
        (all staged results when None, e.g. at the end of the run)."""
        if result_ids is None:
            results, self._results = self._results, []
        else:
            results = [r for r in self._results if r[1] in result_ids]
            self._results = [r for r in self._results if r[1] not in result_ids]
        if not self._entries and not results:
            return
        entries, self._entries = self._entries, []
        t0 = time.perf_counter()
        rows, sizes, types = [], [], {}
        for key, e in entries:
            js = orjson.dumps(e).decode()
            sizes.append(len(js.encode()))
            types[e.get("type", "?")] = types.get(e.get("type", "?"), 0) + 1
            rows.append((key["project_key"], key["session_id"], key.get("subpath") or "", e.get("uuid"), js))
        rrows = []
        for sid, tid, name, content in results:
            js = orjson.dumps(content).decode()
            sizes.append(len(js.encode()))
            types["tool_result(full)"] = types.get("tool_result(full)", 0) + 1
            rrows.append((sid, tid, name, js))
        c = await self._c()
        async with c.transaction():
            async with c.cursor() as cur:
                if rows:
                    await cur.executemany(self._insert_sql(), rows)
                if rrows:
                    await cur.executemany(RESULT_INSERT.format(table=self.result_table), rrows)
        self.result_rows += len(rrows)
        self.appends.append(AppendStat(time.time(), len(entries) + len(results), sum(sizes), max(sizes),
                                       (time.perf_counter() - t0) * 1000, types))


def step_options(store: StepPgStore) -> dict[str, Any]:
    """ClaudeAgentOptions overrides for step-cadence persistence with `store`."""
    from claude_agent_sdk import HookMatcher
    return {"session_store": store, "session_store_flush": "eager", "max_buffer_size": SDK_BUFFER,
            "hooks": {"PostToolUse": [HookMatcher(matcher=None, hooks=[store.post_tool_use_hook])]}}

