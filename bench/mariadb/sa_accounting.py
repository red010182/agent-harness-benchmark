"""Per-transaction write accounting for a SQLAlchemy engine (shared by SQLAlchemy-based harness stores).

SQLAlchemy events on the (sync) engine record, per committed transaction: bytes of the parameters of
every INSERT/UPDATE/DELETE (str as UTF-8, bytes as is), the largest single value, statement counts per
table and the transaction time (begin -> commit). Same definition as bench.mariadb.adk_store.
Depends on SQLAlchemy only, so it also runs in the separate OpenAI Agents SDK venv.
"""

from __future__ import annotations

import re
import time
from dataclasses import asdict, dataclass, field
from typing import Any

from sqlalchemy import event

TABLE_RE = re.compile(r"^\s*(?:INSERT\s+(?:IGNORE\s+)?INTO|UPDATE|DELETE\s+FROM)\s+`?(\w+)`?", re.I)


@dataclass
class TxnStat:
    ts: float
    n_statements: int
    bytes: int
    max_entry_bytes: int
    ms: float
    types: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _size(v: Any) -> int:
    if isinstance(v, str):
        return len(v.encode())
    if isinstance(v, (bytes, bytearray)):
        return len(v)
    return 0


def _params(parameters: Any, executemany: bool) -> list[Any]:
    if parameters is None:
        return []
    out: list[Any] = []
    for r in (parameters if executemany else [parameters]):
        out.extend(r.values() if isinstance(r, dict) else r)
    return out


class TxnAccounting:
    def __init__(self, sync_engine: Any) -> None:
        self.appends: list[TxnStat] = []
        self._open: dict[int, dict[str, Any]] = {}
        event.listen(sync_engine, "begin", self._begin)
        event.listen(sync_engine, "before_cursor_execute", self._exec)
        event.listen(sync_engine, "commit", self._commit)
        event.listen(sync_engine, "rollback", self._rollback)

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
