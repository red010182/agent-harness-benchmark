"""Google ADK's own DatabaseSessionService on MariaDB, with write accounting (decision 2026-11-28).

ADK is used as shipped: `DatabaseSessionService("mysql+aiomysql://…")`, schema v1 (tables sessions,
events, app_states, user_states, adk_internal_metadata). ADK commits one transaction per appended
event (a model response, a tool response), with `SELECT … FOR UPDATE` on the session row; we keep
that cadence and report it. Event payloads are LONGTEXT on MySQL (ADK's DynamicJSON).

Accounting: SQLAlchemy events on the engine record, per committed transaction, the bytes of the
parameters of every INSERT/UPDATE/DELETE (str as UTF-8, bytes as is), the largest single value,
the statement count per table and the transaction time (begin -> commit).

Driver: aiomysql 0.3.2 (the async PyMySQL). Its connect() has no max_allowed_packet option and no
client-side cap (verified 2026-11-28: 30 MB and 60 MB LONGTEXT inserts succeed), so the server's
64 MiB max_allowed_packet is the only limit (as for the others).
"""

from __future__ import annotations

import re
import time
from dataclasses import dataclass, field
from typing import Any

from sqlalchemy import event

from bench.mariadb import conn

ADK_TABLES = ["events", "sessions", "app_states", "user_states", "adk_internal_metadata"]
TABLE_RE = re.compile(r"^\s*(?:INSERT\s+(?:IGNORE\s+)?INTO|UPDATE|DELETE\s+FROM)\s+`?(\w+)`?", re.I)


@dataclass
class TxnStat:
    ts: float
    n_statements: int
    bytes: int
    max_entry_bytes: int
    ms: float
    types: dict[str, int] = field(default_factory=dict)


def _size(v: Any) -> int:
    if isinstance(v, str):
        return len(v.encode())
    if isinstance(v, (bytes, bytearray)):
        return len(v)
    return 0


def _params(parameters: Any, executemany: bool) -> list[Any]:
    if parameters is None:
        return []
    rows = parameters if executemany else [parameters]
    out: list[Any] = []
    for r in rows:
        out.extend(r.values() if isinstance(r, dict) else r)
    return out


def db_url(database: str | None = None) -> str:
    return f"mysql+aiomysql://{conn.USER}:{conn.PASSWORD}@{conn.HOST}:{conn.PORT}/{database or conn.DATABASE}"


class AdkMariaStore:
    """Owns the ADK session service and the per-transaction write accounting."""

    def __init__(self, database: str | None = None) -> None:
        from google.adk.sessions import DatabaseSessionService
        self.service = DatabaseSessionService(db_url(database))
        self.appends: list[TxnStat] = []
        self._open: dict[int, dict[str, Any]] = {}
        eng = self.service.db_engine.sync_engine
        event.listen(eng, "begin", self._begin)
        event.listen(eng, "before_cursor_execute", self._exec)
        event.listen(eng, "commit", self._commit)
        event.listen(eng, "rollback", self._rollback)

    def _begin(self, c: Any) -> None:
        self._open[id(c)] = {"t0": time.perf_counter(), "n": 0, "bytes": 0, "max": 0, "types": {}}

    def _exec(self, c: Any, _cursor: Any, statement: str, parameters: Any, _ctx: Any, executemany: bool) -> None:
        m = TABLE_RE.match(statement)
        tx = self._open.get(id(c))
        if not m or tx is None:
            return
        sizes = [_size(v) for v in _params(parameters, executemany)]
        tx["n"] += 1
        tx["bytes"] += sum(sizes)
        tx["max"] = max([tx["max"], *sizes])
        key = f"{statement.split()[0].upper()} {m.group(1)}"
        tx["types"][key] = tx["types"].get(key, 0) + 1

    def _commit(self, c: Any) -> None:
        tx = self._open.pop(id(c), None)
        if tx and tx["n"]:
            self.appends.append(TxnStat(time.time(), tx["n"], tx["bytes"], tx["max"],
                                        (time.perf_counter() - tx["t0"]) * 1000, tx["types"]))

    def _rollback(self, c: Any) -> None:
        self._open.pop(id(c), None)

    async def close(self) -> None:
        await self.service.close() if hasattr(self.service, "close") else await self.service.db_engine.dispose()
