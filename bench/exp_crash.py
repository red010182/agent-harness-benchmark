"""Crash in the middle of a turn, then resume from the DB on a fresh machine (user request 2026-11-26).

One turn of N tool calls (0.8 MB each). The fake MCP never answers call K+1 (index K), so steps
0..K-1 are complete and the harness is inside a tool call. The harness process group (Python, plus
the Claude Code CLI or the dsh runtime) is then SIGKILLed. The restore uses only PostgreSQL
(+ MinIO for offload): DA reloads the thread and continues (LangGraph resume, input None); SDK and
DSH restore as in exp_resume and send "continue". The fake LLM retries a step once if its result
is an error (a crash closer), like a model would.

Measured (from the fake servers' logs):
  redone_calls      query_wafer calls beyond one per step. The hung call counts: it was received,
                    so its side effect may have happened.
  extra_llm         model requests beyond the N+1 a clean run needs
  recovery_s        SIGKILL -> first model request after the resume
Baseline "no checkpoint" (only chat messages; the whole turn reruns): K+1 redone calls, K+1 extra
requests (computed, not run).

Part 1 and the recovery each run in their own new process (the recovery time includes start-up).

Usage: python -m bench.exp_crash [--n 100] [--k 50] [--variants base,offload] [--sides da,sdk,dsh]
  (internal: python -m bench.exp_crash worker|resume <side> <variant> <out> <dsn> [info.json])
"""

from __future__ import annotations

import argparse
import asyncio
import os
import signal
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Any

from bench.common import dbmetrics as db
from bench.common import offload, procs
from bench.common.config import DEFAULT_SEED

DIST = "fixed-0.8mb"
CONTINUE = "Continue querying wafers with query_wafer until you are told to stop."
ROOT = Path(__file__).resolve().parents[1]


def ids(side: str, variant: str) -> dict[str, str]:
    return {"thread": f"crash-{variant}-{side}", "prefix": f"crash/{side}"}


# ---------------------------------------------------------------- part 1 (child process, gets killed)

async def worker(side: str, variant: str, out: Path, dsn: str) -> None:
    i = ids(side, variant)
    off = variant == "offload"
    if side == "da":
        from bench.da.agent import run_conversation
        from bench.da.offload_mw import OffloadMiddleware
        from bench.da.step_saver import StepBatchedPostgresSaver
        mw = (OffloadMiddleware(offload.Offloader(prefix=i["prefix"])),) if off else ()
        async with StepBatchedPostgresSaver.from_conn_string(dsn) as saver:
            await saver.setup()
            await run_conversation(i["thread"], checkpointer=saver, middleware=mw)
    elif side == "sdk":
        from bench.sdk.agent import new_run, run_conversation
        from bench.sdk.step_store import StepPgStore, step_options
        store = StepPgStore(dsn)
        await store.setup()
        run = new_run(out)
        (out / f"crash_{variant}_sdk.root").write_text(str(run.config_dir.parent))
        await run_conversation(run, **step_options(store), **({"mcp_url": procs.PROXY_MCP_URL} if off else {}))
    else:
        from bench.dsh.agent import header_source, new_run, run_conversation
        from bench.dsh.pg_mirror import DshPgMirror
        run = new_run(out, session_id=i["thread"])
        (out / f"crash_{variant}_dsh.root").write_text(str(run.home))
        m = DshPgMirror(dsn, header_source=header_source(run))
        m.setup()
        from bench.dsh.agent import variant_kwargs
        await asyncio.to_thread(run_conversation, run, on_event=m.on_event,
                                **variant_kwargs(variant, "crash/dsh-spill"))


# ---------------------------------------------------------------- resume (fresh process state)

async def resume(side: str, variant: str, out: Path) -> dict[str, Any]:
    i = ids(side, variant)
    off = variant == "offload"
    mcp = {"mcp_url": procs.PROXY_MCP_URL} if off else {}
    if side == "da":
        from bench.da.agent import run_conversation
        from bench.da.offload_mw import OffloadMiddleware
        from bench.da.step_saver import StepBatchedPostgresSaver
        mw = (OffloadMiddleware(offload.Offloader(prefix=i["prefix"])),) if off else ()
        async with StepBatchedPostgresSaver.from_conn_string(db.DSN) as saver:
            await run_conversation(i["thread"], checkpointer=saver, middleware=mw, resume=True)
            await saver.aflush()
        return {"how": "LangGraph resume from the last checkpoint (input None)"}
    if side == "sdk":
        import psycopg

        from bench.sdk.agent import SDKRun, run_conversation
        from bench.sdk.restore import restore_tool_results_cache
        from bench.sdk.step_store import StepPgStore, step_options
        with psycopg.connect(db.DSN) as c:
            sids = [r[0] for r in c.execute("SELECT DISTINCT session_id FROM sdk_session_entry")]
        assert len(sids) == 1, sids
        root = Path((out / f"crash_{variant}_sdk.root").read_text())
        root.rename(root.with_name(root.name + ".orig"))
        (root / "config").mkdir(parents=True)
        (root / "cwd").mkdir()
        cache = restore_tool_results_cache(db.DSN, sids[0]) if not off else {"files": 0}
        store = StepPgStore(db.DSN)
        await store.setup()
        run = SDKRun(config_dir=root / "config", cwd=root / "cwd")
        await run_conversation(run, prompt=CONTINUE, resume=sids[0], **step_options(store), **mcp)
        await store.commit()
        await store.close()
        return {"how": "SDK SessionStore resume + 'continue'", "cache_files": cache["files"],
                "result_subtype": getattr(run.result, "subtype", None)}
    from bench.dsh.agent import new_run, run_conversation
    from bench.dsh.pg_mirror import DshPgMirror
    from bench.dsh.restore import restore_session
    home = Path((out / f"crash_{variant}_dsh.root").read_text())
    home.rename(home.with_name(home.name + ".orig"))
    run = new_run(out, session_id=i["thread"])
    rs = restore_session(db.DSN, i["thread"], run.home, run.cwd)
    m = DshPgMirror(db.DSN)
    m.setup()
    from bench.dsh.agent import variant_kwargs
    await asyncio.to_thread(run_conversation, run, prompt=CONTINUE, resume=True, on_event=m.on_event,
                            **variant_kwargs(variant, "crash/dsh-spill"))
    m.close()
    return {"how": "log rebuilt from PG + dsh resume_session + 'continue'", "restored_events": rs["events"],
            "finish_reason": run.finish_reason}


def _measure(n: int, k: int, t_kill: float) -> dict[str, Any]:
    llm, mcp = procs.llm_log(), procs.mcp_log()
    calls = [r for r in mcp if r["tool"] == "query_wafer"]
    per_wafer = Counter(r["wafer_id"] for r in calls)
    served = {r["wafer_id"] for r in calls if not r.get("hung")}
    model = [r for r in llm if r["kind"] in ("tool_use", "final_text")]
    after = [r["ts"] for r in llm if r["ts"] > t_kill and r["kind"] != "count_tokens"]
    return {
        "calls_total": len(calls), "redone_calls": sum(c - 1 for c in per_wafer.values()),
        "redone_steps": sorted(int(w.split("-")[1]) for w, c in per_wafer.items() if c > 1),
        "model_requests": len(model), "extra_llm": len(model) - (n + 1),
        "all_steps_served": len(served) == n, "finished": bool(model) and model[-1]["kind"] == "final_text",
        "recovery_s": round(after[0] - t_kill, 3) if after else None,
        "baseline_no_checkpoint": {"redone_calls": k + 1, "extra_llm": k + 1},
    }


async def run_case(side: str, variant: str, n: int, k: int, out: Path) -> dict[str, Any]:
    dsn = db.use_schema(f"crash_{variant}")
    db.reset_db({"da": db.LG_TABLES, "sdk": db.SDK_TABLES, "dsh": db.DSH_TABLES}[side])
    if variant == "offload":
        offload.clear_prefix(ids(side, variant)["prefix"])
        procs.proxy_run(ids(side, variant)["prefix"])
    elif side == "dsh":
        offload.clear_prefix("crash/dsh-spill")
    procs.start_run(f"crash_{variant}_{side}", n, DIST, DEFAULT_SEED, out, retry_errors=True)
    procs.mcp_hang(k)
    p = subprocess.Popen([sys.executable, "-m", "bench.exp_crash", "worker", side, variant, str(out), dsn],
                         cwd=ROOT, env={**os.environ, "PYTHONPATH": str(ROOT)}, start_new_session=True,
                         stdout=(out / f"crash_{variant}_{side}.worker.log").open("wb"), stderr=subprocess.STDOUT)
    error = None
    try:
        deadline = time.time() + 600
        while not any(r.get("hung") for r in procs.mcp_log()):
            if p.poll() is not None:
                raise RuntimeError(f"worker exited early ({p.returncode})")
            if time.time() > deadline:
                raise TimeoutError("hung call never reached")
            await asyncio.sleep(0.02)
        t_kill = time.time()
        os.killpg(p.pid, signal.SIGKILL)  # crash: no flush, no cleanup
        p.wait()
        procs.mcp_hang(None)
        # recovery in a brand-new process, like a restarted pod (start-up and imports included)
        info_path = out / f"crash_{variant}_{side}.resume.json"
        rp = subprocess.run([sys.executable, "-m", "bench.exp_crash", "resume", side, variant, str(out), dsn,
                             str(info_path)], cwd=ROOT, env={**os.environ, "PYTHONPATH": str(ROOT)},
                            stdout=(out / f"crash_{variant}_{side}.resume.log").open("wb"),
                            stderr=subprocess.STDOUT, timeout=1800)
        if rp.returncode != 0:
            raise RuntimeError(f"resume process failed ({rp.returncode}); see {out}/crash_{variant}_{side}.resume.log")
        import orjson
        info = orjson.loads(info_path.read_bytes())
        res = {"side": side, "variant": variant, "n": n, "k": k, "error": None, **info, **_measure(n, k, t_kill)}
    except Exception as e:  # record, don't hide
        error = f"{type(e).__name__}: {str(e)[:500]}"
        res = {"side": side, "variant": variant, "n": n, "k": k, "error": error}
        if p.poll() is None:
            os.killpg(p.pid, signal.SIGKILL)
        procs.mcp_hang(None)
    finally:
        db.use_schema("public")
    return res


async def main() -> None:
    if len(sys.argv) > 1 and sys.argv[1] == "worker":
        side, variant, out, dsn = sys.argv[2:6]
        await worker(side, variant, Path(out), dsn)
        return
    if len(sys.argv) > 1 and sys.argv[1] == "resume":
        side, variant, out, dsn, info_path = sys.argv[2:7]
        db.DSN = dsn  # this process works in the case's schema
        info = await resume(side, variant, Path(out))
        Path(info_path).write_bytes(db.dumps(info))
        return
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=100)
    ap.add_argument("--k", type=int, default=50)
    ap.add_argument("--variants", default="base,offload")
    ap.add_argument("--sides", default="da,sdk,dsh")
    ap.add_argument("--out", default="results/exp_crash")
    a = ap.parse_args()
    out = Path(a.out).resolve()
    out.mkdir(parents=True, exist_ok=True)
    rows = []
    with procs.fake_servers(out):
        for variant in a.variants.split(","):
            for side in a.sides.split(","):
                r = await run_case(side, variant, a.n, a.k, out)
                rows.append(r)
                print({k: r.get(k) for k in ("variant", "side", "error", "redone_calls", "redone_steps", "extra_llm",
                                             "recovery_s", "all_steps_served", "finished")}, flush=True)
                (out / "rows.json").write_bytes(db.dumps(rows))


if __name__ == "__main__":
    asyncio.run(main())
