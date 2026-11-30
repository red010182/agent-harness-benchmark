"""MariaDB measurements, the counterpart of bench.common.dbmetrics (PostgreSQL).

  redo log bytes    Innodb_os_log_written (global status) delta - InnoDB's WAL equivalent
  binlog bytes      sum of SHOW BINARY LOGS file sizes, delta (ROW format: row images)
  table stats       information_schema.TABLES data+index length after ANALYZE TABLE
  latency           performance_schema.events_statements_summary_by_digest
Sizes of stored values are LENGTH() in bytes (the 1.5 MB rule, like octet_length in PG).
"""

from __future__ import annotations

from collections import defaultdict
from typing import Any

from bench.mariadb import conn

DA_TABLES = ["checkpoints", "checkpoint_blobs", "checkpoint_writes"]
SDK_TABLES = ["sdk_session_entry", "sdk_tool_result"]
DSH_TABLES = ["dsh_session_event", "dsh_session_header"]


def _q(sql: str, args: Any = None) -> list[tuple]:
    c = conn.connect()
    try:
        with c.cursor() as cur:
            cur.execute(sql, args)
            return list(cur.fetchall())
    finally:
        c.close()


def reset(tables: list[str]) -> None:
    c = conn.connect()
    try:
        with c.cursor() as cur:
            for t in tables:
                cur.execute(f"DROP TABLE IF EXISTS `{t}`")
            cur.execute("TRUNCATE performance_schema.events_statements_summary_by_digest")
    finally:
        c.close()


def counters() -> dict[str, int]:
    redo = int(_q("SHOW GLOBAL STATUS LIKE 'Innodb_os_log_written'")[0][1])
    binlog = sum(int(r[1]) for r in _q("SHOW BINARY LOGS"))
    return {"redo": redo, "binlog": binlog}


def delta(a: dict[str, int], b: dict[str, int]) -> dict[str, int]:
    return {k: b[k] - a[k] for k in a}


def table_stats(tables: list[str]) -> dict[str, dict[str, int]]:
    out = {}
    for t in tables:
        if not _q("SELECT 1 FROM information_schema.TABLES WHERE table_schema=%s AND table_name=%s",
                  (conn.DATABASE, t)):
            continue
        _q(f"ANALYZE TABLE `{t}`")
        rows = _q(f"SELECT COUNT(*) FROM `{t}`")[0][0]
        d, i = _q("SELECT data_length, index_length FROM information_schema.TABLES "
                  "WHERE table_schema=%s AND table_name=%s", (conn.DATABASE, t))[0]
        out[t] = {"rows": rows, "total_relation_bytes": int(d) + int(i)}
    return out


def write_latency(pattern: str) -> list[dict[str, Any]]:
    rows = _q("SELECT digest_text, count_star, avg_timer_wait/1e9, max_timer_wait/1e9, sum_timer_wait/1e9 "
              "FROM performance_schema.events_statements_summary_by_digest "
              "WHERE schema_name=%s AND digest_text LIKE %s ORDER BY sum_timer_wait DESC",
              (conn.DATABASE, pattern))
    return [{"query": (q or "")[:90], "calls": n, "mean_ms": round(float(m), 3), "max_ms": round(float(x), 3),
             "total_ms": round(float(t), 1)} for q, n, m, x, t in rows]


def row_stats(sql: str, args: Any = None) -> dict[str, Any]:
    """sql selects (type, byte length) per row."""
    rows = _q(sql, args)
    by_type: dict[str, dict[str, int]] = defaultdict(lambda: {"rows": 0, "bytes": 0, "max": 0})
    for t, n in rows:
        d = by_type[t]
        d["rows"] += 1
        d["bytes"] += int(n)
        d["max"] = max(d["max"], int(n))
    return {"rows": len(rows), "bytes": sum(int(r[1]) for r in rows),
            "max_entry_bytes": max((int(r[1]) for r in rows), default=0), "by_type": dict(by_type)}


def da_value_stats(thread_id: str) -> dict[str, Any]:
    blobs = row_stats("SELECT CONCAT('blob:', channel), LENGTH(blob_data) FROM checkpoint_blobs WHERE thread_id=%s",
                      (thread_id,))
    writes = row_stats("SELECT CONCAT('write:', channel), LENGTH(blob_data) FROM checkpoint_writes WHERE thread_id=%s",
                       (thread_id,))
    cps = row_stats("SELECT 'checkpoint', LENGTH(checkpoint) + LENGTH(metadata) FROM checkpoints WHERE thread_id=%s",
                    (thread_id,))
    by = {**blobs["by_type"], **writes["by_type"], **cps["by_type"]}
    return {"rows": blobs["rows"] + writes["rows"] + cps["rows"],
            "max_entry_bytes": max(blobs["max_entry_bytes"], writes["max_entry_bytes"], cps["max_entry_bytes"]),
            "by_type": by}
