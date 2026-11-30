"""Experiment: N MCP calls x 0.8 MB each; DB write peak / total and checkpoint size, DA vs SDK.

All three write PostgreSQL once per agent step (one model response + its tool calls) and once at
the end of the run (user decision 2026-11-26); full tool results are in the DB on every side.

  DA : deepagents defaults (StateBackend + default eviction) + official AsyncPostgresSaver statements,
       replayed once per step (StepBatchedPostgresSaver)
  SDK: Claude Agent SDK + StepPgStore: transcript entries (eager mirror) + full tool results from a
       PostToolUse hook, one transaction per step. Local disk: CLI log + cache only.
  DSH: DeepSeek Harness + Python PG mirror (one session event per row, jsonb), flush per step

Usage: python -m bench.exp_08mb [--n 100] [--sides da,sdk,dsh] [--out results/exp_08mb]
"""

from __future__ import annotations

import argparse
import asyncio
import time
from pathlib import Path
from typing import Any

from bench.common import dbmetrics as db
from bench.common import procs
from bench.common import offload
from bench.common.config import DEFAULT_SEED

DIST = "fixed-0.8mb"


def check_script(n: int) -> dict[str, Any]:
    """Validate from the fake servers' logs that all n calls ran and none errored."""
    llm = procs.llm_log()
    mcp = procs.mcp_log()
    kinds = [r["kind"] for r in llm]
    errors = [r["step"] if r.get("step") is not None else r["seq"] for r in llm if r.get("last_result_is_error")]
    return {
        "llm_requests": len(llm),
        "llm_kinds": {k: kinds.count(k) for k in set(kinds)},
        "tool_calls": sum(1 for r in mcp if r["tool"] == "query_wafer"),
        "mcp_bytes_each": sorted({r["bytes"] for r in mcp}),
        "tool_result_errors_at": errors,
        "completed": kinds.count("tool_use") == n and kinds[-1] == "final_text" and not errors,
        "max_llm_body_bytes": max((r.get("body_bytes", 0) for r in llm), default=0),
    }


def dir_bytes(p: Path, pattern: str = "*") -> int:
    return sum(f.stat().st_size for f in p.rglob(pattern) if f.is_file())


def _offloader(variant: str, side: str):
    """DA-offload: in-process Offloader for the middleware; base: none."""
    if variant != "offload":
        return None, ()
    prefix = f"exp08/{side}"
    offload.clear_prefix(prefix)
    return offload.Offloader(prefix=prefix), ()


def _proxy(variant: str, side: str) -> dict[str, Any]:
    """SDK/DSH-offload: route MCP through the offloading proxy, with this side's MinIO prefix."""
    if variant != "offload":
        return {}
    prefix = f"exp08/{side}"
    offload.clear_prefix(prefix)
    procs.proxy_run(prefix)
    return {"mcp_url": procs.PROXY_MCP_URL}


def _minio(variant: str, side: str) -> dict[str, Any] | None:
    if variant == "offload":
        return offload.prefix_stats(f"exp08/{side}")
    if side == "dsh":  # DSH-base spills to MinIO through dsh's own spill-policy
        return offload.prefix_stats("exp08/dsh-spill")
    return None


async def run_da(n: int, out: Path, variant: str = "base") -> dict[str, Any]:
    from bench.da.agent import load_state, run_conversation
    from bench.da.step_saver import StepBatchedPostgresSaver

    db.reset_db(db.LG_TABLES)  # only this side's tables: SDK data from an earlier side stays viewable
    run_id, thread = f"exp08_{variant}_da", "exp08-da"
    procs.start_run(run_id, n, DIST, DEFAULT_SEED, out)
    off, middleware = _offloader(variant, "da")
    if off is not None:
        from bench.da.offload_mw import OffloadMiddleware
        middleware = (OffloadMiddleware(off),)
    async with StepBatchedPostgresSaver.from_conn_string(db.DSN) as saver:
        await saver.setup()
        lsn0 = db.wal_lsn()
        t0 = time.perf_counter()
        error = None
        try:
            await run_conversation(thread, checkpointer=saver, middleware=middleware)
        except Exception as e:  # record, don't hide
            error = f"{type(e).__name__}: {str(e)[:500]}"
        await saver.aflush()  # end of run
        elapsed = time.perf_counter() - t0
        lsn1 = db.wal_lsn()
        # logical checkpoint size: load the final state back through the saver and re-serialize it
        t1 = time.perf_counter()
        values = await load_state(thread, saver, middleware=middleware)
        load_s = time.perf_counter() - t1
        state_bytes = {ch: len(saver.serde.dumps_typed(v)[1]) for ch, v in values.items()}

    lg = db.langgraph_stats(thread)
    puts, pw = lg["puts"], lg["put_writes_calls"]
    put_total = sum(p["put_bytes"] for p in puts)
    pw_total = sum(w["bytes"] for w in pw)
    # one DB write = one step flush; its size = the puts + put_writes it carried
    put_by_cid = {p["checkpoint_id"]: p["put_bytes"] for p in puts}
    pw_by_key = {(w["checkpoint_id"], w["task_id"]): w["bytes"] for w in pw}
    flush_bytes = [f.bytes for f in saver.flushes]  # measured on the parameters actually sent
    flush_bytes_from_db = [sum(put_by_cid.get(c, 0) for c in f.checkpoint_ids)
                           + sum(pw_by_key.get(k, 0) for k in set(f.write_keys)) for f in saver.flushes]
    return {
        "side": f"DA-{variant} (deepagents defaults + PostgresSaver statements, per step)",
        "variant": variant, "minio": _minio(variant, "da"),
        "error": error,
        "elapsed_s": round(elapsed, 1),
        "script": check_script(n),
        "wal_bytes": db.wal_bytes(lsn0, lsn1),
        "tables": db.table_stats(db.LG_TABLES),
        "checkpoints": len(puts),
        "final_checkpoint_bytes": sum(state_bytes.values()),
        "final_state_bytes_by_channel": state_bytes,
        "final_load_s": round(load_s, 3),
        "delta_snapshots": {ch: d["rows"] for ch, d in lg["blobs_by_channel"].items() if ch in ("messages", "files")},
        "write_calls": len(saver.flushes),
        "write_peak_per_call_bytes": max(flush_bytes, default=0),
        "flush_ms_p50": sorted(f.ms for f in saver.flushes)[len(saver.flushes) // 2] if saver.flushes else None,
        "flush_ms_max": max((f.ms for f in saver.flushes), default=None),
        "max_single_value_bytes": max([p["max_value_bytes"] for p in puts]
                                      + [d["max"] for d in lg["writes_by_channel"].values()], default=0),
        "write_total_bytes": put_total + pw_total,
        "put_calls": len(puts), "put_total_bytes": put_total,
        "put_writes_calls": len(pw), "put_writes_total_bytes": pw_total,
        "blobs_by_channel": lg["blobs_by_channel"],
        "writes_by_channel": lg["writes_by_channel"],
        "pg_latency": db.write_latency("%checkpoint%"),
        "_series": [{"i": i, "bytes": b, "n_statements": f.n_statements, "ms": round(f.ms, 1)}
                    for i, (b, f) in enumerate(zip(flush_bytes, saver.flushes))],
        "_flush_bytes_from_db": flush_bytes_from_db,
        "_puts": [{k: p[k] for k in ("i", "put_bytes", "new_blobs")} for p in puts],
        "_put_writes": pw,
    }


async def run_sdk(n: int, out: Path, variant: str = "base") -> dict[str, Any]:
    from bench.sdk.agent import new_run, run_conversation
    from bench.sdk.step_store import StepPgStore, step_options

    db.reset_db(db.SDK_TABLES)  # only this side's tables: DA data stays viewable
    procs.start_run(f"exp08_{variant}_sdk", n, DIST, DEFAULT_SEED, out)
    mcp = _proxy(variant, "sdk")
    store = StepPgStore(db.DSN)
    await store.setup()
    lsn0 = db.wal_lsn()
    run = new_run(out)
    t0 = time.perf_counter()
    error = None
    try:
        await run_conversation(run, **step_options(store), **mcp)
    except Exception as e:
        error = f"{type(e).__name__}: {str(e)[:500]}"
    await store.commit()  # end of run (last step + trailing entries)
    elapsed = time.perf_counter() - t0
    lsn1 = db.wal_lsn()
    await store.close()

    ap = store.appends
    st = db.sdk_entry_stats()
    rs = db.sdk_tool_result_stats()
    transcripts = list(run.config_dir.rglob("projects/*/*.jsonl"))
    return {
        "side": f"SDK-{variant} (Claude Agent SDK + StepPgStore: transcript + tool results, per step)",
        "variant": variant, "minio": _minio(variant, "sdk"),
        "error": error,
        "result_subtype": getattr(run.result, "subtype", None),
        "elapsed_s": round(elapsed, 1),
        "script": check_script(n),
        "wal_bytes": db.wal_bytes(lsn0, lsn1),
        "tables": db.table_stats(db.SDK_TABLES),
        "write_calls": len(ap),
        "write_peak_per_call_bytes": max((a.bytes for a in ap), default=0),
        "max_single_value_bytes": max(st["max_entry_bytes"], rs["max_entry_bytes"]),
        "write_total_bytes": sum(a.bytes for a in ap),
        "rows": st["rows"] + rs["rows"],
        "entry_bytes_by_type": {**st["by_type"], "tool_result(full)": rs["by_type"].get("tool_result(full)", {})},
        "append_ms_p50": sorted(a.ms for a in ap)[len(ap) // 2] if ap else None,
        "append_ms_max": max((a.ms for a in ap), default=None),
        "local_disk": {
            "config_dir_bytes": dir_bytes(run.config_dir),
            "tool_results_bytes": dir_bytes(run.config_dir, "tool-results/*"),
            "tool_results_files": len(list(run.config_dir.rglob("tool-results/*"))),
            "transcript_bytes": sum(p.stat().st_size for p in transcripts),
        },
        "pg_latency": db.write_latency("%sdk_session_entry%"),
        "_series": [{"i": i, "bytes": a.bytes, "n_entries": a.n_entries, "max_entry": a.max_entry_bytes,
                     "types": a.types} for i, a in enumerate(ap)],
    }


async def run_dsh(n: int, out: Path, variant: str = "base") -> dict[str, Any]:
    from bench.dsh.agent import new_run, run_conversation
    from bench.dsh.pg_mirror import DshPgMirror

    db.reset_db(db.DSH_TABLES)  # only this side's tables
    procs.start_run(f"exp08_{variant}_dsh", n, DIST, DEFAULT_SEED, out)
    from bench.dsh.agent import variant_kwargs
    _proxy(variant, "dsh")  # offload: proxy prefix exp08/dsh
    if variant == "base":
        offload.clear_prefix("exp08/dsh-spill")
    mcp = variant_kwargs(variant, "exp08/dsh-spill")
    mirror = DshPgMirror(db.DSN)
    mirror.setup()
    lsn0 = db.wal_lsn()
    run = new_run(out, session_id="exp08-dsh")
    t0 = time.perf_counter()
    error = None
    try:
        await asyncio.to_thread(run_conversation, run, on_event=mirror.on_event, **mcp)
    except Exception as e:
        error = f"{type(e).__name__}: {str(e)[:500]}"
    mirror.close()  # final flush
    elapsed = time.perf_counter() - t0
    lsn1 = db.wal_lsn()
    if mirror.errors:
        error = (error or "") + f" mirror: {mirror.errors}"

    ap = mirror.appends
    st = db.dsh_event_stats()
    sessions = run.home / "sessions"
    return {
        "side": f"DSH-{variant} (DeepSeek Harness + Python PG mirror, per step)",
        "variant": variant, "minio": _minio(variant, "dsh"),
        "error": error,
        "result_subtype": run.finish_reason,
        "elapsed_s": round(elapsed, 1),
        "script": check_script(n),
        "wal_bytes": db.wal_bytes(lsn0, lsn1),
        "tables": db.table_stats(db.DSH_TABLES),
        "write_calls": len(ap),
        "write_peak_per_call_bytes": max((a.bytes for a in ap), default=0),
        "max_single_value_bytes": st["max_entry_bytes"],
        "write_total_bytes": sum(a.bytes for a in ap),
        "rows": st["rows"],
        "entry_bytes_by_type": st["by_type"],
        "append_ms_p50": sorted(a.ms for a in ap)[len(ap) // 2] if ap else None,
        "append_ms_max": max((a.ms for a in ap), default=None),
        "local_disk": {
            "dsh_home_bytes": dir_bytes(run.home),
            "session_log_bytes": dir_bytes(sessions, "*.jsonl*") if sessions.exists() else 0,
            # every file the runtime wrote outside the profile tree (a spill file would show up here)
            "files": {str(p.relative_to(run.home)): p.stat().st_size for p in run.home.rglob("*")
                      if p.is_file() and p.relative_to(run.home).parts[0] not in ("profiles", "cwd")
                      and p.name != "bench.patch.yml"},
        },
        "pg_latency": db.write_latency("%dsh_session_event%"),
        "_series": [{"i": i, "bytes": a.bytes, "n_entries": a.n_entries, "max_entry": a.max_entry_bytes,
                     "types": a.types} for i, a in enumerate(ap)],
    }


def mb(x: int | None) -> str:
    return "-" if x is None else f"{x / 1e6:,.2f} MB"


def print_summary(results: dict[str, dict[str, Any]]) -> None:
    rows = [
        ("完成 / 工具呼叫次數", lambda r: f"{r['script']['completed']} / {r['script']['tool_calls']}"),
        ("錯誤", lambda r: r["error"] or (r["script"]["tool_result_errors_at"] or "無")),
        ("端到端時間", lambda r: f"{r['elapsed_s']} s"),
        ("DB 寫入次數（每 step 一個交易）", lambda r: r["write_calls"]),
        ("單次寫入峰值（一個 step 的交易）", lambda r: mb(r["write_peak_per_call_bytes"])),
        ("單一值最大（octet_length）", lambda r: mb(r["max_single_value_bytes"])),
        ("寫入總量（應用層 bytes）", lambda r: mb(r["write_total_bytes"])),
        ("WAL 產生量", lambda r: mb(r["wal_bytes"])),
        ("最終 checkpoint 大小（載回 state 序列化）", lambda r: mb(r.get("final_checkpoint_bytes"))),
        ("DeltaChannel 快照數 messages/files", lambda r: r.get("delta_snapshots", "-")),
        ("表格總大小", lambda r: mb(sum(t["total_relation_bytes"] for t in r["tables"].values()))),
        ("LLM 最大請求 body", lambda r: mb(r["script"]["max_llm_body_bytes"])),
        ("MinIO 物件數 / 寫入量", lambda r: "-" if not r.get("minio") else
         f"{r['minio']['objects']} / {mb(r['minio']['bytes'])}"),
    ]
    sides = list(results)
    print(f"{'指標':34s}" + "".join(f"{s:>24s}" for s in sides))
    for name, fn in rows:
        print(f"{name:34s}" + "".join(f"{str(fn(results[s])):>24s}" for s in sides))


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=100)
    ap.add_argument("--sides", default="da,sdk,dsh")
    ap.add_argument("--variant", default="base", choices=["base", "offload"])
    ap.add_argument("--out", default=None, help="default: results/exp_08mb (base) or results/exp_08mb_offload")
    a = ap.parse_args()
    out = Path(a.out or ("results/exp_08mb" if a.variant == "base" else "results/exp_08mb_offload"))
    db.use_schema("public" if a.variant == "base" else "offload")
    out.mkdir(parents=True, exist_ok=True)
    results = {}
    with procs.fake_servers(out):
        for side in a.sides.split(","):
            fn = {"da": run_da, "sdk": run_sdk, "dsh": run_dsh}[side]
            r = await fn(a.n, out, a.variant)
            (out / f"{side}.json").write_bytes(db.dumps(r))
            results[side] = r
    print_summary(results)


if __name__ == "__main__":
    asyncio.run(main())
