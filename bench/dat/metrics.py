"""What DAT writes: the Temporal server's PostgreSQL (its own container, so WAL is Temporal's alone) and the
workflow history itself (event count, bytes, largest event: the per-payload blob limit applies per event)."""

from __future__ import annotations

import os
import time
from typing import Any

import psycopg

TEMPORAL_PG_DSN = os.environ.get("BENCH_TEMPORAL_PG_DSN", "postgresql://temporal:temporal@127.0.0.1:55433/postgres")
DATABASES = ("temporal", "temporal_visibility")


def _dsn(db: str) -> str:
    return TEMPORAL_PG_DSN.rsplit("/", 1)[0] + f"/{db}"


def pg_available() -> bool:
    try:
        with psycopg.connect(TEMPORAL_PG_DSN, connect_timeout=2):
            return True
    except psycopg.Error:
        return False


def wal_lsn() -> str:
    with psycopg.connect(TEMPORAL_PG_DSN, autocommit=True) as c:
        return c.execute("SELECT pg_current_wal_insert_lsn()::text").fetchone()[0]


def wal_bytes(start: str, end: str) -> int:
    with psycopg.connect(TEMPORAL_PG_DSN, autocommit=True) as c:
        return int(c.execute("SELECT pg_wal_lsn_diff(%s::pg_lsn, %s::pg_lsn)", (end, start)).fetchone()[0])


def idle_wal_rate(seconds: float = 10.0) -> float:
    """WAL bytes per second with no workflow running: the server's own background writes (shards, queues)."""
    a = wal_lsn()
    time.sleep(seconds)
    return wal_bytes(a, wal_lsn()) / seconds


def disk_bytes() -> dict[str, int]:
    """On-disk size of each Temporal database and of its history table (page granularity, 8 KiB)."""
    out: dict[str, int] = {}
    for db in DATABASES:
        with psycopg.connect(_dsn(db), autocommit=True) as c:
            out[db] = c.execute("SELECT pg_database_size(current_database())").fetchone()[0]
            if db == "temporal":
                out["history_node"] = c.execute("SELECT pg_total_relation_size('history_node')").fetchone()[0]
    return out


def table_stats(top: int = 8) -> dict[str, dict[str, Any]]:
    """Largest tables of each Temporal database (rows, total relation bytes)."""
    out: dict[str, dict[str, Any]] = {}
    for db in DATABASES:
        with psycopg.connect(_dsn(db), autocommit=True) as c:
            rows = c.execute(
                "SELECT relname, n_live_tup, pg_total_relation_size(relid) FROM pg_stat_user_tables "
                "ORDER BY 3 DESC LIMIT %s", (top,)).fetchall()
            total = c.execute("SELECT pg_database_size(current_database())").fetchone()[0]
        out[db] = {"database_bytes": total, "tables": {r[0]: {"rows": r[1], "total_relation_bytes": r[2]}
                                                       for r in rows}}
    return out


async def history_stats(client: Any, wid: str) -> dict[str, Any]:
    """Events of the workflow's latest run: count, bytes (protobuf size), largest event, and the activity
    inputs (ActivityTaskScheduled) and results (ActivityTaskCompleted) that carry the graph state."""
    h = client.get_workflow_handle(wid)
    hist = await h.fetch_history()
    sizes = [e.ByteSize() for e in hist.events]
    sched = [e.ByteSize() for e in hist.events if e.HasField("activity_task_scheduled_event_attributes")]
    done = [e.ByteSize() for e in hist.events if e.HasField("activity_task_completed_event_attributes")]
    d = await h.describe()
    info = d.raw_description.workflow_execution_info
    return {"events": len(sizes), "event_bytes_total": sum(sizes), "event_bytes_max": max(sizes, default=0),
            "history_size_bytes": info.history_size_bytes, "history_length": info.history_length,
            "activities": len(sched), "activity_input_bytes_total": sum(sched),
            "activity_input_bytes_max": max(sched, default=0), "activity_result_bytes_total": sum(done),
            "_event_sizes": sizes}
