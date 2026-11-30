"""PostgreSQL mirror for DeepSeek Harness sessions: one session event per row (jsonb).

The dsh runtime (TypeScript) owns its native persistence; the Python SDK only sees the
`session.event` notifications, which carry the exact events the runtime persists (verified
event-by-event against session.v4.jsonl). This mirror writes them to PostgreSQL from Python,
the same way PostgresSessionStore mirrors Claude Code transcripts.

Flush cadence (user decision 2026-11-26, same on all three harnesses): one transaction per agent
step, at `step/end`, plus `turn/end` and a final flush on close. Writes run on a writer thread so the SDK's reader thread never blocks on PG.
Rows are idempotent per (session_id, seq). Every flush is timed and sized into `self.appends`.

The log's header line (id, createdAt, cwd, isSeeded, delegationDepth) is not sent as a
notification; `header_source(session_id)` reads it from the runtime's own log once, and the first
flush that finds it stores it in dsh_session_header. With header + events, bench.dsh.restore
rebuilds the native log on a fresh machine.
"""

from __future__ import annotations

import queue
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable

import orjson
import psycopg

TABLE = "dsh_session_event"

HEADER_TABLE = "dsh_session_header"

DDL = f"""
CREATE TABLE IF NOT EXISTS {HEADER_TABLE} (
    session_id  text        PRIMARY KEY,
    header      jsonb       NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS {TABLE} (
    id          bigserial PRIMARY KEY,
    session_id  text        NOT NULL,
    seq         integer     NOT NULL,
    type        text        NOT NULL,
    event       jsonb       NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (session_id, seq)
);
"""

INSERT = f"""
INSERT INTO {TABLE} (session_id, seq, type, event) VALUES (%s, %s, %s, %s::jsonb)
ON CONFLICT (session_id, seq) DO NOTHING
"""

_FLUSH = object()
_STOP = object()


@dataclass
class AppendStat:
    ts: float
    n_entries: int
    bytes: int           # sum of serialized event sizes sent in this call
    max_entry_bytes: int
    ms: float
    types: dict[str, int] = field(default_factory=dict)


class DshPgMirror:
    def __init__(self, dsn: str, flush_on: tuple[str, ...] = ("step/end", "turn/end"),
                 header_source: Callable[[str], dict[str, Any] | None] | None = None) -> None:
        self.dsn = dsn
        self.header_source = header_source
        self._have_header: set[str] = set()
        self.flush_on = flush_on
        self.appends: list[AppendStat] = []
        self.errors: list[str] = []
        self._q: queue.Queue[Any] = queue.Queue()
        self._thread: threading.Thread | None = None

    def setup(self) -> None:
        with psycopg.connect(self.dsn, autocommit=True) as c:
            c.execute(DDL)
        self._thread = threading.Thread(target=self._writer, name="dsh-pg-mirror", daemon=True)
        self._thread.start()

    def on_event(self, session_id: str, event: dict[str, Any]) -> None:
        """Called from the SDK reader side; never blocks on PG."""
        self._q.put((session_id, event))
        if event.get("type") in self.flush_on:
            self._q.put(_FLUSH)

    def close(self) -> None:
        if self._thread is not None:
            self._q.put(_STOP)
            self._thread.join()
            self._thread = None

    def _writer(self) -> None:
        conn = psycopg.connect(self.dsn, autocommit=True)
        pending: list[tuple[str, dict[str, Any]]] = []
        try:
            while True:
                item = self._q.get()
                if item is _FLUSH or item is _STOP:
                    if pending:
                        try:
                            self._write(conn, pending)
                        except Exception as e:  # record, keep the run going; reported by the runner
                            self.errors.append(f"{type(e).__name__}: {str(e)[:300]}")
                        pending = []
                    if item is _STOP:
                        return
                else:
                    pending.append(item)
        finally:
            conn.close()

    def _write(self, conn: psycopg.Connection, batch: list[tuple[str, dict[str, Any]]]) -> None:
        t0 = time.perf_counter()
        rows, sizes, types = [], [], {}
        for sid, e in batch:
            js = orjson.dumps(e).decode()
            sizes.append(len(js.encode()))
            t = e.get("type", "?")
            types[t] = types.get(t, 0) + 1
            rows.append((sid, e["seq"], t, js))
        headers = []
        if self.header_source is not None:
            for sid in {sid for sid, _e in batch} - self._have_header:
                h = self.header_source(sid)
                if h is not None:
                    headers.append((sid, orjson.dumps(h).decode()))
        with conn.transaction():
            with conn.cursor() as cur:
                cur.executemany(INSERT, rows)
                if headers:
                    cur.executemany(f"INSERT INTO {HEADER_TABLE} (session_id, header) VALUES (%s, %s::jsonb) "
                                    "ON CONFLICT (session_id) DO NOTHING", headers)
        self._have_header.update(sid for sid, _h in headers)
        self.appends.append(AppendStat(time.time(), len(batch), sum(sizes), max(sizes),
                                       (time.perf_counter() - t0) * 1000, types))

    # ---------------------------------------------------------------- read back

    def load_header(self, session_id: str) -> dict[str, Any] | None:
        with psycopg.connect(self.dsn, autocommit=True) as c:
            r = c.execute(f"SELECT header FROM {HEADER_TABLE} WHERE session_id=%s", (session_id,)).fetchone()
        return r[0] if r else None

    def load(self, session_id: str) -> list[dict[str, Any]]:
        with psycopg.connect(self.dsn, autocommit=True) as c:
            rows = c.execute(f"SELECT event FROM {TABLE} WHERE session_id=%s ORDER BY seq",
                             (session_id,)).fetchall()
        return [r[0] for r in rows]
