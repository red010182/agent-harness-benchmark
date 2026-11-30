"""PostgreSQL measurements shared by both harnesses: reset, WAL, table stats, per-write sizes."""

from __future__ import annotations

from collections import defaultdict
from typing import Any

import orjson
import psycopg

from bench.common.config import PG_DSN

LG_TABLES = ["checkpoints", "checkpoint_blobs", "checkpoint_writes", "checkpoint_migrations"]
SDK_TABLES = ["sdk_session_entry", "sdk_tool_result"]
DSH_TABLES = ["dsh_session_event", "dsh_session_header"]


DSN = PG_DSN  # current schema's DSN; use_schema() switches it (each variant has its own schema)


def use_schema(schema: str) -> str:
    """Point all measurements (and the returned DSN for savers/stores) at `schema`."""
    global DSN
    with psycopg.connect(PG_DSN, autocommit=True) as c:
        c.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    DSN = PG_DSN if schema == "public" else f"{PG_DSN}?options=-csearch_path%3D{schema}"
    return DSN


def connect() -> psycopg.Connection:
    return psycopg.connect(DSN, autocommit=True)


def reset_db(tables: list[str] | None = None) -> None:
    """Drop benchmark tables so a run starts empty. Pass one side's tables to keep the other side's data."""
    with connect() as c:
        for t in (tables if tables is not None else LG_TABLES + SDK_TABLES + DSH_TABLES):
            c.execute(f"DROP TABLE IF EXISTS {t} CASCADE")
        c.execute("SELECT public.pg_stat_statements_reset()")
        c.execute("CHECKPOINT")


def wal_lsn() -> str:
    with connect() as c:
        return c.execute("SELECT pg_current_wal_insert_lsn()::text").fetchone()[0]


def wal_bytes(start: str, end: str) -> int:
    with connect() as c:
        return int(c.execute("SELECT pg_wal_lsn_diff(%s::pg_lsn, %s::pg_lsn)", (end, start)).fetchone()[0])


def table_stats(tables: list[str]) -> dict[str, dict[str, int]]:
    out = {}
    with connect() as c:
        for t in tables:
            if c.execute("SELECT to_regclass(%s)", (t,)).fetchone()[0] is None:
                continue
            rows = c.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
            size = c.execute("SELECT pg_total_relation_size(%s)", (t,)).fetchone()[0]
            out[t] = {"rows": rows, "total_relation_bytes": size}
    return out


def write_latency(pattern: str) -> dict[str, Any]:
    """Mean/max execution time of matching statements from pg_stat_statements (server side)."""
    with connect() as c:
        rows = c.execute(
            "SELECT query, calls, mean_exec_time, max_exec_time, total_exec_time FROM public.pg_stat_statements "
            "WHERE query ILIKE %s ORDER BY total_exec_time DESC", (pattern,)).fetchall()
    return [{"query": q[:90], "calls": n, "mean_ms": round(m, 3), "max_ms": round(x, 3), "total_ms": round(t, 1)}
            for q, n, m, x, t in rows]


# ---------------------------------------------------------------- LangGraph


def langgraph_stats(thread_id: str) -> dict[str, Any]:
    """Per-put / per-put_writes sizes reconstructed from the official PostgresSaver tables.

    A put() writes one `checkpoints` row plus a `checkpoint_blobs` row for every channel whose
    version changed; a blob (channel, version) seen for the first time belongs to the first
    checkpoint that references it. put_writes() rows are grouped by (checkpoint_id, task_id).
    Sizes are raw octet_length (the 1.5MB rule); pg_column_size (after TOAST compression) is kept too.
    """
    with connect() as c:
        cps = c.execute(
            "SELECT checkpoint_id, octet_length(checkpoint::text), octet_length(metadata::text), "
            "checkpoint->'channel_versions' FROM checkpoints WHERE thread_id=%s AND checkpoint_ns='' "
            "ORDER BY checkpoint_id", (thread_id,)).fetchall()
        blobs = c.execute(
            "SELECT channel, version, type, coalesce(octet_length(blob),0), coalesce(pg_column_size(blob),0) "
            "FROM checkpoint_blobs WHERE thread_id=%s AND checkpoint_ns=''", (thread_id,)).fetchall()
        writes = c.execute(
            "SELECT checkpoint_id, task_id, channel, coalesce(octet_length(blob),0) "
            "FROM checkpoint_writes WHERE thread_id=%s", (thread_id,)).fetchall()

    blob_size = {(ch, ver): (raw, stored) for ch, ver, _t, raw, stored in blobs}
    seen: set[tuple[str, str]] = set()
    puts = []
    for i, (cid, cp_bytes, md_bytes, versions) in enumerate(cps):
        versions = versions or {}
        new = [(ch, str(v)) for ch, v in versions.items() if (ch, str(v)) not in seen and (ch, str(v)) in blob_size]
        seen.update(new)
        new_bytes = {ch: blob_size[(ch, v)][0] for ch, v in new}
        full = sum(blob_size[(ch, str(v))][0] for ch, v in versions.items() if (ch, str(v)) in blob_size)
        puts.append({
            "i": i, "checkpoint_id": cid, "checkpoint_row_bytes": cp_bytes + md_bytes,
            "new_blob_bytes": sum(new_bytes.values()), "new_blobs": new_bytes,
            "put_bytes": cp_bytes + md_bytes + sum(new_bytes.values()),
            "max_value_bytes": max([cp_bytes, *new_bytes.values()]),
            "blob_referenced_bytes": full,  # non-delta channels only; delta channels have no per-version blob
        })

    by_task: dict[tuple[str, str], int] = defaultdict(int)
    for cid, task, _ch, raw in writes:
        by_task[(cid, task)] += raw

    per_channel_blobs: dict[str, dict[str, int]] = defaultdict(lambda: {"rows": 0, "bytes": 0, "max": 0, "stored": 0})
    for ch, _v, _t, raw, stored in blobs:
        d = per_channel_blobs[ch]
        d["rows"] += 1
        d["bytes"] += raw
        d["stored"] += stored
        d["max"] = max(d["max"], raw)
    per_channel_writes: dict[str, dict[str, int]] = defaultdict(lambda: {"rows": 0, "bytes": 0, "max": 0})
    for _cid, _task, ch, raw in writes:
        d = per_channel_writes[ch]
        d["rows"] += 1
        d["bytes"] += raw
        d["max"] = max(d["max"], raw)

    return {
        "puts": puts,
        "put_writes_calls": [{"checkpoint_id": k[0], "task_id": k[1], "bytes": v} for k, v in by_task.items()],
        "blobs_by_channel": dict(per_channel_blobs),
        "writes_by_channel": dict(per_channel_writes),
    }


# ---------------------------------------------------------------- SDK store


def sdk_entry_stats(session_id: str | None = None) -> dict[str, Any]:
    return _row_stats("SELECT entry->>'type', octet_length(entry::text), pg_column_size(entry) "
                      "FROM sdk_session_entry", session_id)


def sdk_tool_result_stats(session_id: str | None = None) -> dict[str, Any]:
    return _row_stats("SELECT 'tool_result(full)', octet_length(content::text), pg_column_size(content) "
                      "FROM sdk_tool_result", session_id)


def dsh_event_stats(session_id: str | None = None) -> dict[str, Any]:
    return _row_stats("SELECT type, octet_length(event::text), pg_column_size(event) FROM dsh_session_event",
                      session_id)


def _row_stats(q: str, session_id: str | None) -> dict[str, Any]:
    with connect() as c:
        rows = c.execute(q + (" WHERE session_id=%s" if session_id else ""),
                         (session_id,) if session_id else ()).fetchall()
    by_type: dict[str, dict[str, int]] = defaultdict(lambda: {"rows": 0, "bytes": 0, "max": 0})
    for t, raw, _stored in rows:
        d = by_type[t]
        d["rows"] += 1
        d["bytes"] += raw
        d["max"] = max(d["max"], raw)
    return {
        "rows": len(rows),
        "bytes": sum(r[1] for r in rows),
        "stored_bytes": sum(r[2] for r in rows),
        "max_entry_bytes": max((r[1] for r in rows), default=0),
        "by_type": dict(by_type),
    }


def dumps(obj: Any) -> bytes:
    return orjson.dumps(obj, option=orjson.OPT_INDENT_2, default=str)
