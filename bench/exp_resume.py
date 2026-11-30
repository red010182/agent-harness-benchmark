"""Resume from the DB on a fresh machine, same procedure on all three harnesses (decision 2026-11-26).

  1. part 1: N1 tool calls (0.8 MB each) to a final answer, persisted per step as in exp_08mb
  2. fresh machine: the process objects are dropped and local state is moved away (kept, renamed
     `*.orig`, logs are kept for audit); only PostgreSQL (+ MinIO for offload) is used
  3. restore + resume: DA reloads the thread from the saver; SDK uses its SessionStore resume
     (+ tool-results cache rebuilt from sdk_tool_result for base); DSH rebuilds its native log from PG
  4. part 2: "continue" -> N2 more tool calls to a final answer

Check (harness-agnostic, from the fake LLM): the first model request after the resume must contain
every tool result of the last request before it, with the same size and CRC32 (the model sees the
same context), and the run must finish all N1 + N2 calls without errors.

Usage: python -m bench.exp_resume [--n1 3] [--n2 2] [--variants base,offload] [--sides da,sdk,dsh]
"""

from __future__ import annotations

import argparse
import asyncio
import shutil
import time
from pathlib import Path
from typing import Any

from bench.common import dbmetrics as db
from bench.common import offload, procs
from bench.common.config import DEFAULT_SEED

DIST = "fixed-0.8mb"
CONTINUE = "Continue querying wafers with query_wafer until you are told to stop."


def _context_check(llm: list[dict], n_before: int) -> dict[str, Any]:
    pre = llm[n_before - 1]["history_results"] or {}
    post = llm[n_before]["history_results"] or {}
    lost = sorted((k for k in pre if k not in post), key=int)
    changed = sorted((k for k in pre if k in post and pre[k][:2] != post[k][:2]), key=int)
    return {"results_before": len(pre), "results_after": len(post), "lost": lost, "changed": changed,
            "context_restored": bool(pre) and not lost and not changed}


def _script(llm: list[dict], mcp: list[dict], n_total: int) -> dict[str, Any]:
    kinds = [r["kind"] for r in llm]
    return {"tool_calls": sum(1 for r in mcp if r["tool"] == "query_wafer"),
            "errors_at": [r.get("step") for r in llm if r.get("last_result_is_error")],
            "completed": kinds.count("tool_use") == n_total and kinds[-1] == "final_text"}


def _prefix(variant: str, side: str) -> str | None:
    if variant != "offload":
        return None
    p = f"resume/{side}"
    offload.clear_prefix(p)
    return p


# ---------------------------------------------------------------- DA

async def case_da(variant: str, n1: int, n2: int, out: Path, snapshot_frequency: int | None = None) -> dict[str, Any]:
    from bench.da.agent import load_state, run_conversation
    from bench.da.offload_mw import OffloadMiddleware
    from bench.da.step_saver import StepBatchedPostgresSaver

    thread = f"resume-{variant}-da"
    prefix = _prefix(variant, "da")
    sf = snapshot_frequency

    def mw():
        return (OffloadMiddleware(offload.Offloader(prefix=prefix)),) if prefix else ()

    async with StepBatchedPostgresSaver.from_conn_string(db.DSN) as saver:
        await saver.setup()
        await saver.adelete_thread(thread)
        t_part1 = time.time()
        await run_conversation(thread, checkpointer=saver, middleware=mw(), snapshot_frequency=sf)
        await saver.aflush()
    n_before = len(procs.llm_log())
    # fresh machine: a new saver/graph; DA keeps nothing locally. Explicit load = what resume reads.
    async with StepBatchedPostgresSaver.from_conn_string(db.DSN) as saver:
        t0 = time.perf_counter()
        values = await load_state(thread, saver, middleware=mw(), snapshot_frequency=sf)
        load_s = time.perf_counter() - t0
    procs.extend_run(n1 + n2)
    t_resume = time.time()
    t0 = time.perf_counter()
    async with StepBatchedPostgresSaver.from_conn_string(db.DSN) as saver:
        restore = {"total_s": 0.0, "note": "nothing to restore: the graph reloads the thread from the saver"}
        await run_conversation(thread, checkpointer=saver, middleware=mw(), prompt=CONTINUE, snapshot_frequency=sf)
        await saver.aflush()
    return {"restore": restore, "part2_s": round(time.perf_counter() - t0, 2), "n_before": n_before,
            "load_s": round(load_s, 3), "loaded_messages": len(values["messages"]),
            "snapshot_frequency": sf or 50, "t_part1": t_part1, "t_resume": t_resume}


# ---------------------------------------------------------------- SDK

async def case_sdk(variant: str, n1: int, n2: int, out: Path) -> dict[str, Any]:
    from bench.sdk.agent import SDKRun, new_run, run_conversation
    from bench.sdk.restore import restore_tool_results_cache
    from bench.sdk.step_store import StepPgStore, step_options

    mcp = {"mcp_url": procs.PROXY_MCP_URL} if _prefix(variant, "sdk") else {}
    if mcp:
        procs.proxy_run(f"resume/sdk")
    store = StepPgStore(db.DSN)
    await store.setup()
    run = new_run(out)
    t_part1 = time.time()
    await run_conversation(run, **step_options(store), **mcp)
    await store.commit()
    await store.close()
    n_before = len(procs.llm_log())
    sid = run.session_id

    # fresh machine: move the local CLI dirs away (kept as *.orig); same workspace path recreated
    root = run.config_dir.parent
    orig = root.with_name(root.name + ".orig")
    root.rename(orig)
    (root / "config").mkdir(parents=True)
    (root / "cwd").mkdir()
    run2 = SDKRun(config_dir=root / "config", cwd=root / "cwd")
    t0 = time.perf_counter()
    key_rows = await StepPgStore(db.DSN)._load_by_session(sid)  # explicit load = what resume reads
    load_s = time.perf_counter() - t0
    t_resume = time.time()
    t0 = time.perf_counter()
    cache = restore_tool_results_cache(db.DSN, sid) if variant == "base" else {"files": 0, "bytes": 0}
    procs.extend_run(n1 + n2)
    store2 = StepPgStore(db.DSN)
    await store2.setup()
    t1 = time.perf_counter()
    await run_conversation(run2, prompt=CONTINUE, resume=sid, **step_options(store2), **mcp)
    await store2.commit()
    await store2.close()
    return {"restore": {**cache, "total_s": round(t1 - t0, 3),
                        "note": "transcript loaded by the SDK's own SessionStore resume"},
            "part2_s": round(time.perf_counter() - t1, 2), "n_before": n_before, "session_id": sid,
            "load_s": round(load_s, 3), "loaded_entries": key_rows, "t_part1": t_part1, "t_resume": t_resume,
            "resumed_session_id": run2.session_id, "result_subtype": getattr(run2.result, "subtype", None),
            "orig_dir": str(orig)}


# ---------------------------------------------------------------- DSH

async def case_dsh(variant: str, n1: int, n2: int, out: Path) -> dict[str, Any]:
    from bench.dsh.agent import header_source, new_run, run_conversation
    from bench.dsh.pg_mirror import DshPgMirror
    from bench.dsh.restore import restore_session

    from bench.dsh.agent import variant_kwargs
    if _prefix(variant, "dsh"):
        procs.proxy_run("resume/dsh")
    else:
        offload.clear_prefix("resume/dsh-spill")
    mcp = variant_kwargs(variant, "resume/dsh-spill")
    sid = f"resume-{variant}-dsh"
    run = new_run(out, session_id=sid)
    m = DshPgMirror(db.DSN, header_source=header_source(run))
    m.setup()
    t_part1 = time.time()
    await asyncio.to_thread(run_conversation, run, on_event=m.on_event, **mcp)
    m.close()
    n_before = len(procs.llm_log())

    # fresh machine: a new, empty dsh_home; the old one is kept (renamed) for audit
    orig = run.home.with_name(run.home.name + ".orig")
    run.home.rename(orig)
    run2 = new_run(out, session_id=sid)
    t_resume = time.time()
    t0 = time.perf_counter()
    restore = restore_session(db.DSN, sid, run2.home, run2.cwd)
    procs.extend_run(n1 + n2)
    m2 = DshPgMirror(db.DSN)
    m2.setup()
    t1 = time.perf_counter()
    await asyncio.to_thread(run_conversation, run2, prompt=CONTINUE, resume=True, on_event=m2.on_event, **mcp)
    m2.close()
    return {"restore": {**restore, "total_s": round(t1 - t0, 3)}, "part2_s": round(time.perf_counter() - t1, 2),
            "n_before": n_before, "finish_reason": run2.finish_reason, "orig_dir": str(orig),
            "load_s": restore["read_s"], "loaded_events": restore["events"], "t_part1": t_part1, "t_resume": t_resume,
            "mirror_errors": m.errors + m2.errors}


CASES = {"da": case_da, "sdk": case_sdk, "dsh": case_dsh}


def _ttfr(llm: list[dict], t: float, after: int = 0) -> float | None:
    """Seconds from `t` to the first model request at index >= after (time to first request)."""
    ts = [r["ts"] for r in llm[after:] if r.get("kind") != "count_tokens"]
    return round(ts[0] - t, 3) if ts else None


async def run_case(side: str, variant: str, n1: int, n2: int, out: Path,
                   snapshot_frequency: int | None = None) -> dict[str, Any]:
    db.use_schema(f"resume_{variant}")
    db.reset_db({"da": db.LG_TABLES, "sdk": db.SDK_TABLES, "dsh": db.DSH_TABLES}[side])
    procs.start_run(f"resume_{variant}_{side}", n1, DIST, DEFAULT_SEED, out, record_history=True)
    error = None
    r: dict[str, Any] = {}
    try:
        kw = {"snapshot_frequency": snapshot_frequency} if side == "da" else {}
        r = await CASES[side](variant, n1, n2, out, **kw)
    except Exception as e:  # record, don't hide
        error = f"{type(e).__name__}: {str(e)[:500]}"
    finally:
        db.use_schema("public")
    llm, mcp = procs.llm_log(), procs.mcp_log()
    res = {"side": side, "variant": variant, "n1": n1, "n2": n2, "error": error, **r,
           "script": _script(llm, mcp, n1 + n2)}
    if "n_before" in r and len(llm) > r["n_before"]:
        res["context"] = _context_check(llm, r["n_before"])
        fresh, resumed = _ttfr(llm, r["t_part1"]), _ttfr(llm, r["t_resume"], r["n_before"])
        res["ttfr_fresh_s"], res["ttfr_resume_s"] = fresh, resumed
        res["restore_overhead_s"] = round(resumed - fresh, 3) if fresh is not None and resumed is not None else None
    return res


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n1", type=int, default=3)
    ap.add_argument("--n2", type=int, default=2)
    ap.add_argument("--variants", default="base,offload")
    ap.add_argument("--sides", default="da,sdk,dsh")
    ap.add_argument("--out", default="results/exp_resume")
    a = ap.parse_args()
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    rows = []
    with procs.fake_servers(out):
        for variant in a.variants.split(","):
            for side in a.sides.split(","):
                r = await run_case(side, variant, a.n1, a.n2, out)
                rows.append(r)
                (out / f"{variant}_{side}.json").write_bytes(db.dumps(r))
                c = r.get("context", {})
                print(f"{variant:8s} {side:4s} error={r['error']} completed={r['script']['completed']} "
                      f"calls={r['script']['tool_calls']} context_restored={c.get('context_restored')} "
                      f"({c.get('results_before')}->{c.get('results_after')}) restore={r.get('restore')}")


if __name__ == "__main__":
    asyncio.run(main())
