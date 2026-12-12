"""Phase 7: deepagents on Temporal (DAT-step, DAT-run) under bench.exp_fair's conditions (PLAN.md, 2026-12-12).

Same fake LLM script, same fake MCP behind the same offloading proxy (4,000 tokens -> MinIO handle), same
prompts and N as exp_fair. Temporal server: docker compose `temporal` (auto-setup 1.29.1) on its own
PostgreSQL (`temporal-postgres`, port 55433), so its WAL is Temporal's alone. DAT-run also writes DA's
checkpoints to MariaDB, measured as in exp_fair.

Parts:
  run      N calls x 0.8 MB: history (events, bytes, largest event), Temporal PG WAL and table sizes,
           DAT-run also the MariaDB writes; time, LLM traffic, MinIO
  restore  N in --restore-ns: finish N calls, stop the worker, read the state back (DAT-step: the history;
           DAT-run: the MariaDB checkpoint), start a new worker, continue; context check as in exp_fair
  crash    a worker process is SIGKILLed while call K+1 hangs; a new worker process takes over. Temporal
           notices the lost activity after heartbeat_timeout (BENCH_DAT_HEARTBEAT_S, default 10 s).
  native   no offload (user request 2026-12-12), as exp_fair's native part: the MCP server is called
           directly, deepagents' own eviction keeps full results in the `files` channel; --native-dists
           (default 0.8 MB x 100, 8-20 MB x 10, 70 MB x 2). Shows where Temporal's size limits stop it.
  chatroom one chatroom = one workflow, --turns turns of one tool call each (offload; the fake LLM's
           target is raised by one per turn). Temporal PG growth per chatroom: history bytes, on-disk
           size (databases, history_node), WAL; DAT-run also its MariaDB writes (user request 2026-12-12).
           `daily` scales one chatroom to --users x --chatrooms-per-user chatrooms a day (default
           3,000 users x 10, the user's sizing assumption): a linear estimate, no concurrency measured.

Usage: python -m bench.exp_dat [--parts run,restore,crash,native,chatroom] [--turns 50]
       [--users 3000] [--chatrooms-per-user 10] [--kinds step,run] [--n 100] [--restore-ns 10,100,300]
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

from bench.common import offload, procs
import httpx

from bench.common.config import DEFAULT_SEED, FAKE_LLM_URL
from bench.dat import metrics as tm
from bench.dat import worker as W
from bench.dat.common import HEARTBEAT_S
from bench.exp_fair import CONTINUE, DIST, ROOT, _llm_traffic, _prefix, _ttfr, _write_stats, dumps
from bench.mariadb import conn
from bench.mariadb import metrics as mdb

TURN_TIMEOUT_S = 1800  # a history above limit.historySize.error terminates the workflow; the update then
                       # fails at once (AcceptedUpdateCompletedWorkflow, dev-server probe 2026-12-12); this is a backstop
NATIVE_TURN_TIMEOUT_S = 900  # no offload: a stuck workflow task (e.g. an oversized payload) must not cost 30 min
PROMPT = "Query the wafers one by one with query_wafer until you are told to stop."


def side(kind: str) -> str:
    return f"dat-{kind}"


def _wid(tag: str, kind: str) -> str:
    return f"fair-{tag}-{side(kind)}-{time.time_ns()}"  # closed workflows stay in Temporal: one id per run


async def conversation(client: Any, kind: str, wid: str, prompts: list[str | None]) -> list[str]:
    await W.start(client, kind, wid)
    return [await turn(client, kind, wid, p) for p in prompts]


async def turn(client: Any, kind: str, wid: str, prompt: str | None, timeout_s: float = TURN_TIMEOUT_S) -> str:
    return await asyncio.wait_for(W.turn(client, kind, wid, prompt), timeout_s)


async def status(client: Any, wid: str, settle_s: float = 0.0) -> str:
    """The workflow's status; with settle_s, wait up to that long for it to close and add why it ended. A
    failed update can be reported before the server records the termination (N=300 run, 2026-12-12)."""
    h = client.get_workflow_handle(wid)
    deadline = time.monotonic() + settle_s
    while True:
        st = (await h.describe()).status.name
        if st != "RUNNING" or time.monotonic() >= deadline:
            break
        await asyncio.sleep(1)
    if st == "TERMINATED":
        last = (await h.fetch_history()).events[-1]
        reason = last.workflow_execution_terminated_event_attributes.reason
        return f"{st}: {reason} (event {last.event_id})"
    return st


async def failures(client: Any, wid: str, last: int = 3) -> list[str]:
    """The last failure events in the history (workflow task / activity failures): which limit stopped it."""
    try:
        events = (await client.get_workflow_handle(wid).fetch_history()).events
    except Exception as e:  # e.g. the history itself too large to fetch
        return [f"fetch_history: {type(e).__name__}: {str(e)[:200]}"]
    out = []
    for ev in events:
        for f in ("workflow_task_failed_event_attributes", "activity_task_failed_event_attributes"):
            if ev.HasField(f):
                at = getattr(ev, f)
                cause = getattr(at, "cause", None)
                out.append(f"event {ev.event_id} {f.split('_event')[0]}: cause={cause} {at.failure.message[:200]}")
    return out[-last:]


def _cause(e: BaseException) -> str:
    return f" <- {type(e.__cause__).__name__}: {str(e.__cause__)[:300]}" if e.__cause__ else ""


def _completed(llm: list[dict], n: int) -> bool:
    kinds = [x["kind"] for x in llm]
    return kinds.count("tool_use") == n and bool(kinds) and kinds[-1] == "final_text"


# ---------------------------------------------------------------- part: run

async def part_run(kind: str, n: int, out: Path, client: Any, native: bool = False,
                   dist: str = DIST) -> dict[str, Any]:
    """native=False: through the offloading proxy. native=True: straight to the fab server, no offload."""
    tag = ("native" if native else "run") + ("" if dist == DIST else f"-{dist}")
    conn.use_database(f"fair_{tag}")
    if kind == "run":
        mdb.reset(mdb.DA_TABLES)
    if not native:
        _prefix(tag, side(kind))
    procs.start_run(f"fair_{tag}_{side(kind)}", n, dist, DEFAULT_SEED, out)
    wid = _wid(tag, kind)
    pg = tm.pg_available()
    idle = tm.idle_wal_rate(5) if pg else None
    w0, c0 = (tm.wal_lsn() if pg else None), mdb.counters()
    t0 = time.perf_counter()
    error, rt = None, None
    try:
        async with W.serve(kind, procs.FAKE_MCP_URL if native else procs.PROXY_MCP_URL, client) as info:
            rt = info["run_turn"]  # DAT-run: its flushes include a failed attempt's (RunTurn's finally)
            await W.start(client, kind, wid)
            await turn(client, kind, wid, PROMPT, timeout_s=NATIVE_TURN_TIMEOUT_S if native else TURN_TIMEOUT_S)
            await W.close(client, kind, wid)
    except Exception as e:  # e.g. a history or blob size limit (the workflow is then TERMINATED)
        error = f"{type(e).__name__}: {str(e)[:400]}{_cause(e)}"
    flushes = rt.flushes if rt else []
    elapsed = time.perf_counter() - t0
    w1, c1 = (tm.wal_lsn() if pg else None), mdb.counters()
    hist = await tm.history_stats(client, wid)
    sizes = hist.pop("_event_sizes")
    llm, mcp = procs.llm_log(), procs.mcp_log()
    res: dict[str, Any] = {
        "side": side(kind), "part": tag, "n": n, "dist": dist, "workflow_id": wid, "error": error,
        "elapsed_s": round(elapsed, 2), "completed": _completed(llm, n),
        "tool_calls": sum(1 for x in mcp if x["tool"] == "query_wafer"),
        "workflow_status": await status(client, wid, settle_s=120 if error else 0), "history": hist, "max_single_value_bytes": hist["event_bytes_max"],
        "temporal_pg": {"wal_bytes": tm.wal_bytes(w0, w1), "idle_wal_bytes_per_s": round(idle, 1),
                        "idle_wal_bytes_over_run": round(idle * elapsed), "tables": tm.table_stats()} if pg else None,
        "minio": None if native else offload.prefix_stats(f"fair/{tag}/{side(kind)}"),
        "llm": _llm_traffic(llm),
        "_series_events": sizes,
        **({"failure_events": await failures(client, wid)} if error else {}),
    }
    if kind == "run":  # DA's checkpoints in MariaDB, measured as exp_fair measures DA
        d = mdb.delta(c0, c1)
        res["mariadb"] = {**_write_stats(flushes), "max_single_value_bytes":
                          max((f.max_value_bytes for f in flushes), default=0),
                          "redo_bytes": d["redo"], "binlog_bytes": d["binlog"], "tables": mdb.table_stats(mdb.DA_TABLES)}
        res["_series"] = [{"bytes": a.bytes, "ms": round(a.ms, 2)} for a in flushes]
    return res


# ---------------------------------------------------------------- part: chatroom

USERS = 3000              # sizing assumption for the daily estimate (user, 2026-12-12)
CHATROOMS_PER_USER = 10   # chatrooms per user per day


def daily(res: dict[str, Any], chatrooms: int) -> dict[str, Any]:
    """One chatroom's measured growth times the chatrooms a day (bytes per day, linear estimate)."""
    disk = res["pg_disk_delta_bytes"]
    out = {"chatrooms_per_day": chatrooms,
           "pg_history_node_bytes": disk["history_node"] * chatrooms,
           "pg_disk_bytes": (disk["temporal"] + disk["temporal_visibility"]) * chatrooms,
           "pg_wal_bytes": res["pg_wal_bytes"] * chatrooms,
           "history_bytes": res["history"]["history_size_bytes"] * chatrooms}
    if "mariadb" in res:
        m = res["mariadb"]
        out["mariadb_write_bytes"] = m["write_total_bytes"] * chatrooms
        out["mariadb_redo_binlog_bytes"] = (m["redo_bytes"] + m["binlog_bytes"]) * chatrooms
    return out


async def part_chatroom(kind: str, turns: int, out: Path, client: Any,
                        chatrooms_per_day: int = USERS * CHATROOMS_PER_USER) -> dict[str, Any]:
    """One workflow, `turns` turns, one tool call per turn: what a multi-turn chatroom adds to Temporal's PG."""
    tag = "chatroom"
    conn.use_database(f"fair_{tag}")
    if kind == "run":
        mdb.reset(mdb.DA_TABLES)
    _prefix(tag, side(kind))
    procs.start_run(f"fair_{tag}_{side(kind)}", 0, DIST, DEFAULT_SEED, out)
    wid = _wid(tag, kind)
    d0, w0, c0 = tm.disk_bytes(), tm.wal_lsn(), mdb.counters()
    t0 = time.perf_counter()
    async with W.serve(kind, procs.PROXY_MCP_URL, client) as info:
        await W.start(client, kind, wid)
        for t in range(1, turns + 1):
            httpx.post(f"{FAKE_LLM_URL}/_admin/extend", json={"n": t}).raise_for_status()  # one more tool call
            await turn(client, kind, wid, f"Turn {t}: query the next wafer with query_wafer.")
        await W.close(client, kind, wid)
        flushes = info["run_turn"].flushes if info["run_turn"] else []
    elapsed = time.perf_counter() - t0
    await asyncio.sleep(2)  # let the server finish its writes for the closed workflow
    d1, w1, c1 = tm.disk_bytes(), tm.wal_lsn(), mdb.counters()
    hist = await tm.history_stats(client, wid)
    hist.pop("_event_sizes")
    llm, mcp = procs.llm_log(), procs.mcp_log()
    res: dict[str, Any] = {
        "side": side(kind), "part": tag, "turns": turns, "workflow_id": wid, "elapsed_s": round(elapsed, 2),
        "tool_calls": sum(1 for x in mcp if x["tool"] == "query_wafer"),
        "llm_kinds": dict(Counter(x["kind"] for x in llm)),
        "history": hist, "pg_wal_bytes": tm.wal_bytes(w0, w1),
        "pg_disk_delta_bytes": {k: d1[k] - d0[k] for k in d0},
    }
    if kind == "run":
        d = mdb.delta(c0, c1)
        res["mariadb"] = {**_write_stats(flushes), "redo_bytes": d["redo"], "binlog_bytes": d["binlog"]}
    res["daily"] = daily(res, chatrooms_per_day)
    return res


# ---------------------------------------------------------------- part: restore

async def part_restore(kind: str, n: int, out: Path, client: Any) -> dict[str, Any]:
    conn.use_database("fair_restore")
    if kind == "run":
        mdb.reset(mdb.DA_TABLES)
    _prefix("restore", side(kind))
    procs.start_run(f"fair_restore_{side(kind)}_{n}", n, DIST, DEFAULT_SEED, out, record_history=True)
    wid = _wid("restore", kind)
    res: dict[str, Any] = {"harness": side(kind), "n": n, "workflow_id": wid}
    try:
        t_part1 = time.monotonic()
        async with W.serve(kind, procs.PROXY_MCP_URL, client):  # worker 1: the first N calls
            await conversation(client, kind, wid, [PROMPT])
        n_before = len(procs.llm_log())
        procs.extend_run(n + 1)
        # worker 1 is gone; read the state back from where it lives
        t0 = time.perf_counter()
        if kind == "step":
            hist = await client.get_workflow_handle(wid).fetch_history()
            res["events_loaded"] = len(hist.events)
        else:
            from bench.da.agent import load_state
            from bench.mariadb.da_saver import MariaDBSaver
            async with MariaDBSaver() as s:
                await load_state(wid, s)
        load_s = time.perf_counter() - t0
        t_resume = time.monotonic()
        async with W.serve(kind, procs.PROXY_MCP_URL, client):  # worker 2: a new cache, replays the history
            await turn(client, kind, wid, CONTINUE)
            await W.close(client, kind, wid)
        llm = procs.llm_log()
        pre, post = llm[n_before - 1].get("history_results") or {}, llm[n_before].get("history_results") or {}
        changed = [k for k in pre if k not in post or pre[k][:2] != post[k][:2]]
        fresh, resumed = _ttfr(llm, t_part1), _ttfr(llm, t_resume, n_before)
        kinds = [x["kind"] for x in llm]
        res.update(load_s=round(load_s, 3), ttfr_fresh_s=fresh, ttfr_resume_s=resumed,
                   restore_overhead_s=round(resumed - fresh, 3) if fresh is not None and resumed is not None else None,
                   context_restored=bool(pre) and not changed, results_before=len(pre), results_after=len(post),
                   completed=kinds.count("tool_use") == n + 1 and kinds[-1] == "final_text", error=None)
    except Exception as e:
        res["error"] = f"{type(e).__name__}: {str(e)[:400]}{_cause(e)}"
        res["workflow_status"] = await status(client, wid, settle_s=120)
        res["history"] = {k: v for k, v in (await tm.history_stats(client, wid)).items() if k != "_event_sizes"}
    return res


# ---------------------------------------------------------------- part: crash

def _spawn_worker(kind: str, out: Path, database: str, tag: str) -> subprocess.Popen:
    env = {**os.environ, "PYTHONPATH": str(ROOT)}
    return subprocess.Popen([sys.executable, "-m", "bench.dat.worker", kind, "--mcp-url", procs.PROXY_MCP_URL,
                             "--database", database], cwd=ROOT, env=env, start_new_session=True,
                            stdout=(out / f"fair_crash_{side(kind)}.{tag}.log").open("wb"), stderr=subprocess.STDOUT)


async def part_crash(kind: str, n: int, k: int, out: Path, client: Any) -> dict[str, Any]:
    database = "fair_crash"
    conn.use_database(database)
    if kind == "run":
        mdb.reset(mdb.DA_TABLES)
    _prefix("crash", side(kind))
    procs.start_run(f"fair_crash_{side(kind)}", n, DIST, DEFAULT_SEED, out, retry_errors=True)
    procs.mcp_hang(k)
    wid = _wid("crash", kind)
    res: dict[str, Any] = {"side": side(kind), "n": n, "k": k, "heartbeat_timeout_s": HEARTBEAT_S}
    p = _spawn_worker(kind, out, database, "worker")
    p2 = None
    try:
        await W.start(client, kind, wid)
        upd = asyncio.create_task(W.turn(client, kind, wid, PROMPT))  # the client outlives both workers
        deadline = time.time() + 900
        while not any(x.get("hung") for x in procs.mcp_log()):
            if p.poll() is not None:
                raise RuntimeError(f"worker exited early ({p.returncode})")
            if time.time() > deadline:
                raise TimeoutError("hung call never reached")
            await asyncio.sleep(0.02)
        m_kill = time.monotonic()
        os.killpg(p.pid, signal.SIGKILL)
        p.wait()
        procs.mcp_hang(None)
        m_spawn = time.monotonic()
        p2 = _spawn_worker(kind, out, database, "resume")
        await asyncio.wait_for(upd, 1800)
        await W.close(client, kind, wid)
        llm, mcp = procs.llm_log(), procs.mcp_log()
        calls = [x for x in mcp if x["tool"] == "query_wafer"]
        per = Counter(x["wafer_id"] for x in calls)
        model = [x for x in llm if x["kind"] in ("tool_use", "final_text")]
        after = [x["mono"] for x in llm if x["mono"] > m_kill and x["kind"] != "count_tokens"]
        acts = sorted(after + [x["mono"] for x in calls if x["mono"] > m_kill])
        res.update(error=None, redone_calls=sum(v - 1 for v in per.values()),
                   redone_steps=sorted(int(w.split("-")[1]) for w, v in per.items() if v > 1),
                   extra_llm=len(model) - (n + 1), recovery_s=round(after[0] - m_kill, 3) if after else None,
                   first_activity_s=round(acts[0] - m_kill, 3) if acts else None,
                   worker_spawn_after_kill_s=round(m_spawn - m_kill, 3), clock="monotonic",
                   all_steps_served=len({x["wafer_id"] for x in calls if not x.get("hung")}) == n,
                   finished=bool(model) and model[-1]["kind"] == "final_text")
    except Exception as e:
        res["error"] = f"{type(e).__name__}: {str(e)[:400]}"
        procs.mcp_hang(None)
    finally:
        for proc in (p, p2):
            if proc is not None and proc.poll() is None:
                os.killpg(proc.pid, signal.SIGKILL)
    return res


# ---------------------------------------------------------------- main

async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--parts", default="run,restore,crash")
    ap.add_argument("--kinds", default="step,run")
    ap.add_argument("--n", type=int, default=100)
    ap.add_argument("--restore-ns", default="10,100,300")
    ap.add_argument("--k", type=int, default=50)
    ap.add_argument("--native-dists", default="fixed-0.8mb:100,huge-only:10,fixed-70mb:2",
                    help="no-offload runs as dist:n pairs (part native)")
    ap.add_argument("--turns", type=int, default=50, help="turns per chatroom (part chatroom)")
    ap.add_argument("--users", type=int, default=USERS, help="users, for the chatroom part's daily estimate")
    ap.add_argument("--chatrooms-per-user", type=int, default=CHATROOMS_PER_USER,
                    help="chatrooms per user per day, for the daily estimate")
    ap.add_argument("--out", default="results/exp_fair")
    a = ap.parse_args()
    out = Path(a.out).resolve()
    out.mkdir(parents=True, exist_ok=True)
    parts, kinds = a.parts.split(","), a.kinds.split(",")
    client = await W.connect()
    with procs.fake_servers(out):
        if "run" in parts:
            for kind in kinds:
                r = await part_run(kind, a.n, out, client)
                (out / f"run_{side(kind)}.json").write_bytes(dumps(r))
                print("run", side(kind), {k: r[k] for k in ("error", "completed", "elapsed_s", "max_single_value_bytes")},
                      r["history"]["history_size_bytes"], flush=True)
        if "restore" in parts:
            rows = []
            for n in map(int, a.restore_ns.split(",")):
                for kind in kinds:
                    r = await part_restore(kind, n, out, client)
                    rows.append(r)
                    print("restore", r, flush=True)
                    (out / "restore_dat.json").write_bytes(dumps(rows))
        if "native" in parts:  # no offload, as exp_fair's native part
            for dist, n in [(d, int(c)) for d, c in (x.split(":") for x in a.native_dists.split(","))]:
                for kind in kinds:
                    r = await part_run(kind, n, out, client, native=True, dist=dist)
                    (out / f"native_{dist}_{side(kind)}.json").write_bytes(dumps(r))
                    print("native", dist, side(kind), {k: r[k] for k in ("error", "completed", "tool_calls",
                          "elapsed_s", "workflow_status", "max_single_value_bytes")},
                          r["history"]["history_size_bytes"], (r.get("mariadb") or {}).get("max_single_value_bytes"),
                          flush=True)
        if "chatroom" in parts:
            for kind in kinds:
                r = await part_chatroom(kind, a.turns, out, client, a.users * a.chatrooms_per_user)
                (out / f"chatroom_{a.turns}_{side(kind)}.json").write_bytes(dumps(r))
                print("chatroom", side(kind), {k: r[k] for k in ("tool_calls", "elapsed_s", "pg_wal_bytes",
                      "pg_disk_delta_bytes")}, r["history"]["history_size_bytes"],
                      {k: round(v / 1e9, 1) for k, v in r["daily"].items() if k != "chatrooms_per_day"}, "GB/day",
                      flush=True)
        if "crash" in parts:
            rows = []
            for kind in kinds:
                r = await part_crash(kind, a.n, a.k, out, client)
                rows.append(r)
                print("crash", r, flush=True)
                (out / "crash_dat.json").write_bytes(dumps(rows))


if __name__ == "__main__":
    asyncio.run(main())
