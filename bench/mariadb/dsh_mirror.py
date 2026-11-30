"""DeepSeek Harness session mirror on MariaDB: one session event per row (JSON), one transaction per
step (`step/end`, plus `turn/end` and a final flush on close). Port of bench.dsh.pg_mirror.DshPgMirror;
writes run on a writer thread so the SDK's reader never blocks. The log header (not sent as a
notification) is read once from the runtime's own log and stored in dsh_session_header, so
bench.mariadb.restore can rebuild the native log on a fresh machine.
"""

from __future__ import annotations

import queue
import threading
import time
from typing import Any, Callable

import orjson

from bench.mariadb import conn
from bench.sdk.pg_session_store import AppendStat

DDL = [
    """CREATE TABLE IF NOT EXISTS dsh_session_header (
        session_id VARCHAR(191) PRIMARY KEY, header JSON NOT NULL,
        created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)) ENGINE=InnoDB""",
    """CREATE TABLE IF NOT EXISTS dsh_session_event (
        id BIGINT AUTO_INCREMENT PRIMARY KEY, session_id VARCHAR(191) NOT NULL, seq INT NOT NULL,
        type VARCHAR(128) NOT NULL, event JSON NOT NULL,
        created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
        UNIQUE KEY uq_seq (session_id, seq)) ENGINE=InnoDB""",
]
INSERT = "INSERT IGNORE INTO dsh_session_event (session_id, seq, type, event) VALUES (%s,%s,%s,%s)"
_FLUSH, _STOP = object(), object()


class DshMariaMirror:
    def __init__(self, database: str | None = None, flush_on: tuple[str, ...] = ("step/end", "turn/end"),
                 header_source: Callable[[str], dict[str, Any] | None] | None = None) -> None:
        self.database = database or conn.DATABASE
        self.flush_on = flush_on
        self.header_source = header_source
        self._have_header: set[str] = set()
        self.appends: list[AppendStat] = []
        self.errors: list[str] = []
        self._q: queue.Queue[Any] = queue.Queue()
        self._thread: threading.Thread | None = None

    def setup(self) -> None:
        c = conn.connect(self.database)
        try:
            with c.cursor() as cur:
                for d in DDL:
                    cur.execute(d)
        finally:
            c.close()
        self._thread = threading.Thread(target=self._writer, name="dsh-maria-mirror", daemon=True)
        self._thread.start()

    def on_event(self, session_id: str, event: dict[str, Any]) -> None:
        self._q.put((session_id, event))
        if event.get("type") in self.flush_on:
            self._q.put(_FLUSH)

    def close(self) -> None:
        if self._thread is not None:
            self._q.put(_STOP)
            self._thread.join()
            self._thread = None

    def _writer(self) -> None:
        c = conn.connect(self.database, autocommit=False)
        pending: list[tuple[str, dict[str, Any]]] = []
        try:
            while True:
                item = self._q.get()
                if item is _FLUSH or item is _STOP:
                    if pending:
                        try:
                            self._write(c, pending)
                        except Exception as e:  # recorded; the runner reports it
                            big = max(len(orjson.dumps(ev)) for _sid, ev in pending)
                            self.errors.append(f"commit of seq {pending[0][1].get('seq')}..{pending[-1][1].get('seq')} "
                                               f"failed (largest event {big} bytes): {type(e).__name__}: {str(e)[:200]}")
                            try:  # a packet over max_allowed_packet drops the connection
                                c.rollback()
                            except Exception:
                                pass
                            try:
                                c.close()
                            except Exception:
                                pass
                            c = conn.connect(self.database, autocommit=False)
                        pending = []
                    if item is _STOP:
                        return
                else:
                    pending.append(item)
        finally:
            c.close()

    def _write(self, c, batch: list[tuple[str, dict[str, Any]]]) -> None:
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
        with c.cursor() as cur:
            cur.executemany(INSERT, rows)
            if headers:
                cur.executemany("INSERT IGNORE INTO dsh_session_header (session_id, header) VALUES (%s,%s)", headers)
        c.commit()
        self._have_header.update(sid for sid, _h in headers)
        self.appends.append(AppendStat(time.time(), len(batch), sum(sizes), max(sizes),
                                       (time.perf_counter() - t0) * 1000, types))

    # ---------------------------------------------------------------- read back

    def load_header(self, session_id: str) -> dict[str, Any] | None:
        c = conn.connect(self.database)
        try:
            with c.cursor() as cur:
                cur.execute("SELECT header FROM dsh_session_header WHERE session_id=%s", (session_id,))
                r = cur.fetchone()
        finally:
            c.close()
        return orjson.loads(r[0]) if r else None

    def load(self, session_id: str) -> list[dict[str, Any]]:
        c = conn.connect(self.database)
        try:
            with c.cursor() as cur:
                cur.execute("SELECT event FROM dsh_session_event WHERE session_id=%s ORDER BY seq", (session_id,))
                rows = cur.fetchall()
        finally:
            c.close()
        return [orjson.loads(r[0]) for r in rows]
