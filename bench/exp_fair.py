"""Fair comparison on MariaDB (user request 2026-11-27).

Same mechanism on every harness (DA, SDK, DSH, and ADK since 2026-11-28):
  * DB: MariaDB 11.4 (max_allowed_packet 64 MiB, ROW binlog), our MariaDB persistence per harness
      DA : bench.mariadb.da_saver.MariaDBSaver (LangGraph checkpoints)
      SDK: bench.mariadb.sdk_store.MariaDBStepStore (SessionStore + PostToolUse hook)
      DSH: bench.mariadb.dsh_mirror.DshMariaMirror (session events)
      ADK: google-adk's own DatabaseSessionService (bench.mariadb.adk_store), one transaction per event
      OAI: openai-agents' own SQLAlchemySession (bench.oai.agent, separate venv envs/openai_agents,
           run as a subprocess); our DDL only adds the VARCHAR lengths its create_tables lacks on MySQL
  * large tool results: the same MCP proxy for everyone (bench.mcp_proxy): results above 4,000 tokens
    (16,000 chars) go to MinIO, the harness and the model get a ~2 KB handle; read_object reads back.
    DA uses no middleware, DSH's spill is off, SDK's results are handles before Claude Code sees them.
  * one DB transaction per agent step, plus one at the end of the run.

Parts:
  run      N calls x 0.8 MB: time, DB writes (count, mean, p50, peak, largest value, total),
           InnoDB redo and binlog bytes, table size, MinIO, LLM traffic
  restore  N in --restore-ns: finish N calls, move local state away, restore from the DB only,
           continue; check the model's context is unchanged; load time and restore overhead.
           DA also runs with DeltaChannel snapshots off ("da-nosnap").
  crash    N calls, SIGKILL while call K+1 is in flight, recover in a new process from the DB only.
  limits   DA with deepagents' default eviction (full results in the `files` channel, no offload),
           to see what the 64 MiB packet limit does to its DeltaChannel snapshots.

Usage: python -m bench.exp_fair [--parts run,restore,crash,limits] [--n 100] [--restore-ns 10,100,300] [--k 50]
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
from types import SimpleNamespace
from pathlib import Path
from typing import Any

import orjson

from bench.common import offload, procs
from bench.common.config import DEFAULT_SEED
from bench.mariadb import conn
from bench.mariadb import metrics as mdb
from bench.mariadb.adk_store import ADK_TABLES

DIST = "fixed-0.8mb"
CONTINUE = "Continue querying wafers with query_wafer until you are told to stop."
ROOT = Path(__file__).resolve().parents[1]
SIDES = ("da", "sdk", "dsh", "adk", "oai")
OAI_TABLES = ["agent_messages", "agent_sessions"]
TABLES = {"da": mdb.DA_TABLES, "sdk": mdb.SDK_TABLES, "dsh": mdb.DSH_TABLES, "adk": ADK_TABLES,
          "oai": OAI_TABLES}
OAI_PROJECT = ROOT / "envs" / "openai_agents"


def dumps(o: Any) -> bytes:
    return orjson.dumps(o, option=orjson.OPT_INDENT_2, default=str)


def dir_bytes(p: Path) -> int:
    return sum(f.stat().st_size for f in p.rglob("*") if f.is_file()) if p.exists() else 0


def _prefix(tag: str, side: str) -> str:
    p = f"fair/{tag}/{side}"
    offload.clear_prefix(p)
    procs.proxy_run(p)
    return p


def _llm_traffic(llm: list[dict]) -> dict[str, Any]:
    body = [r.get("body_bytes", 0) for r in llm if r.get("kind") != "count_tokens"]
    return {"requests": len(body), "sum_bytes": sum(body), "max_bytes": max(body, default=0)}


def _write_stats(appends: list[Any]) -> dict[str, Any]:
    b = sorted(a.bytes for a in appends)
    ms = sorted(a.ms for a in appends)
    return {"write_calls": len(b), "write_total_bytes": sum(b), "write_mean_bytes": (sum(b) / len(b)) if b else 0,
            "write_p50_bytes": b[len(b) // 2] if b else 0, "write_peak_bytes": b[-1] if b else 0,
            "write_ms_p50": ms[len(ms) // 2] if ms else None, "write_ms_max": ms[-1] if ms else None}


# ---------------------------------------------------------------- one conversation per side

async def run_side(side: str, n: int, out: Path, tag: str, *, sid: str, prompt: str | None = None,
                   resume: bool = False, home: Path | None = None, snapshot_frequency: int | None = None,
                   native: bool = False, resume_invocation: bool = False,
                   message_type: str = "TEXT") -> dict[str, Any]:
    """Run (or resume) one conversation; returns write stats and run handles.
    native=False: through the offloading proxy. native=True: no offload, straight to the fab server
    (DA: deepagents' eviction into `files`; SDK: full results via the hook; DSH: spill off, full events)."""
    proxy = {} if native else {"mcp_url": procs.PROXY_MCP_URL}
    if side == "oai":
        stats = out / f"oai_stats_{sid}_{int(time.time() * 1000)}.json"
        cmd = ["uv", "run", "--project", str(OAI_PROJECT), "python", "-m", "bench.oai.agent", "run", "--sid", sid,
               "--database", conn.DATABASE, "--mcp-url", proxy.get("mcp_url", procs.FAKE_MCP_URL),
               "--stats", str(stats), "--message-type", message_type]
        cmd += (["--resume"] if resume else []) + (["--prompt", prompt] if prompt else [])
        env = {k: v for k, v in os.environ.items() if k != "VIRTUAL_ENV"} | {"PYTHONPATH": str(ROOT)}
        with (out / f"oai_{sid}.log").open("ab") as log:
            p = await asyncio.create_subprocess_exec(*cmd, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
            rc = await p.wait()
        st = orjson.loads(stats.read_bytes()) if stats.exists() else {"appends": [], "error": f"no stats, rc={rc}"}
        appends = [SimpleNamespace(**a) for a in st["appends"]]
        if st.get("error"):
            err = RuntimeError(st["error"])
            err.flushes = appends  # type: ignore[attr-defined]
            raise err
        return {"appends": appends, "oai": {k: v for k, v in st.items() if k != "appends"},
                "max_value": max((a.max_entry_bytes for a in appends), default=0)}
    if side == "adk":
        from bench.adk.agent import APP, USER, run_conversation as adk_run
        from bench.mariadb.adk_store import AdkMariaStore
        store = AdkMariaStore()
        try:
            if not resume and await store.service.get_session(app_name=APP, user_id=USER, session_id=sid):
                await store.service.delete_session(app_name=APP, user_id=USER, session_id=sid)
            out_r = await adk_run(sid, store.service, prompt=prompt, resume_invocation=resume_invocation, **proxy)
        except Exception as e:
            e.flushes = store.appends  # type: ignore[attr-defined]
            raise
        finally:
            await store.close()
        return {"appends": store.appends, "adk": out_r,
                "max_value": max((a.max_entry_bytes for a in store.appends), default=0)}
    if side == "da":
        from bench.da.agent import run_conversation
        from bench.mariadb.da_saver import MariaDBSaver
        kw = proxy
        saver = MariaDBSaver()
        saver.setup()
        try:
            if not resume:
                await saver.adelete_thread(sid)
            await run_conversation(sid, checkpointer=saver, snapshot_frequency=snapshot_frequency,
                                   **({"prompt": prompt} if prompt else {}), **kw)
            await saver.aflush()
        except Exception as e:
            e.flushes = saver.flushes  # type: ignore[attr-defined]  # commits that succeeded
            raise
        finally:
            saver.close()
        flushes = saver.flushes
        return {"appends": flushes, "max_value": max((f.max_value_bytes for f in flushes), default=0)}
    if side == "sdk":
        from bench.mariadb.sdk_store import MariaDBStepStore, step_options
        from bench.sdk.agent import SDKRun, new_run, run_conversation
        store = MariaDBStepStore()
        await store.setup()
        run = SDKRun(config_dir=home / "config", cwd=home / "cwd") if home else new_run(out)
        extra = {"resume": sid} if resume else {}
        await run_conversation(run, **({"prompt": prompt} if prompt else {}), **step_options(store), **proxy, **extra)
        await store.commit()
        await store.close()
        return {"appends": store.appends, "run": run, "session_id": run.session_id,
                "max_value": max((a.max_entry_bytes for a in store.appends), default=0)}
    from bench.dsh.agent import header_source, new_run, run_conversation, variant_kwargs
    from bench.mariadb.dsh_mirror import DshMariaMirror
    run = new_run(out, session_id=sid)
    m = DshMariaMirror(header_source=header_source(run))
    m.setup()
    if resume:
        from bench.dsh.restore import restore_session
        restore = restore_session(None, sid, run.home, run.cwd, mirror=DshMariaMirror())
    dsh_kw = {"spill_prefix": None} if native else variant_kwargs("offload", "")
    await asyncio.to_thread(run_conversation, run, **({"prompt": prompt} if prompt else {}), resume=resume,
                            on_event=m.on_event, **dsh_kw)
    m.close()
    if m.errors:
        raise RuntimeError(f"mirror errors: {m.errors}")
    res = {"appends": m.appends, "run": run, "max_value": max((a.max_entry_bytes for a in m.appends), default=0)}
    if resume:
        res["restore"] = restore
    return res


# ---------------------------------------------------------------- part: run

async def part_run(side: str, n: int, out: Path, native: bool = False, dist: str = DIST,
                   message_type: str = "TEXT") -> dict[str, Any]:
    tag = ("native" if native else "run") + ("" if dist == DIST else f"-{dist}")
    da_native = native
    conn.use_database(f"fair_{tag}")
    mdb.reset(TABLES[side])
    if not da_native:
        _prefix(tag, side)
    procs.start_run(f"fair_{tag}_{side}", n, dist, DEFAULT_SEED, out)
    c0 = mdb.counters()
    t0 = time.perf_counter()
    error, r = None, {"appends": [], "max_value": 0}
    try:
        r = await run_side(side, n, out, tag, sid=f"fair-{tag}-{side}", native=native, message_type=message_type)
    except Exception as e:  # recorded, e.g. a value above max_allowed_packet
        error = f"{type(e).__name__}: {str(e)[:400]}"
        done = getattr(e, "flushes", None) or getattr(e.__cause__, "flushes", None) or []
        r = {"appends": done, "max_value": max((getattr(f, "max_value_bytes", None) or getattr(f, "max_entry_bytes", 0)
                                                for f in done), default=0)}
    elapsed = time.perf_counter() - t0
    c1 = mdb.counters()
    llm, mcp = procs.llm_log(), procs.mcp_log()
    kinds = [x["kind"] for x in llm]
    res = {
        "side": side, "part": tag, "n": n, "dist": dist, "error": error, "elapsed_s": round(elapsed, 2),
        **({"message_type": message_type} if side == "oai" else {}),
        "completed": kinds.count("tool_use") == n and bool(kinds) and kinds[-1] == "final_text",
        "tool_calls": sum(1 for x in mcp if x["tool"] == "query_wafer"),
        **_write_stats(r["appends"]), "max_single_value_bytes": r["max_value"],
        "redo_bytes": mdb.delta(c0, c1)["redo"], "binlog_bytes": mdb.delta(c0, c1)["binlog"],
        "tables": mdb.table_stats(TABLES[side]),
        "minio": offload.prefix_stats(f"fair/{tag}/{side}") if not da_native else None,
        "llm": _llm_traffic(llm),
        "latency": mdb.write_latency("INSERT%"),
        "_series": [{"bytes": a.bytes, "ms": round(a.ms, 2)} for a in r["appends"]],
    }
    if side == "sdk" and "run" in r:
        res["local_disk_bytes"] = dir_bytes(r["run"].config_dir)
    if side == "dsh" and "run" in r:
        res["local_disk_bytes"] = dir_bytes(r["run"].home / "sessions")
    return res


# ---------------------------------------------------------------- part: restore

def _ttfr(llm: list[dict], t: float, after: int = 0) -> float | None:
    ts = [x["mono"] for x in llm[after:] if x.get("kind") != "count_tokens"]  # t is time.monotonic()
    return round(ts[0] - t, 3) if ts else None


async def part_restore(name: str, n: int, out: Path) -> dict[str, Any]:
    from bench.da.agent import NO_SNAPSHOT, load_state
    side = "da" if name.startswith("da") else name
    sf = NO_SNAPSHOT if name == "da-nosnap" else None
    conn.use_database("fair_restore")
    mdb.reset(TABLES[side])
    _prefix("restore", side)
    procs.start_run(f"fair_restore_{name}_{n}", n, DIST, DEFAULT_SEED, out, record_history=True)
    sid = f"fair-restore-{name}"
    error = None
    res: dict[str, Any] = {"harness": name, "n": n}
    try:
        t_part1 = time.monotonic()
        r1 = await run_side(side, n, out, "restore", sid=sid, snapshot_frequency=sf)
        n_before = len(procs.llm_log())
        procs.extend_run(n + 1)
        # fresh machine: drop local state (kept as *.orig), then measure the DB read alone
        t0 = time.perf_counter()
        if side == "da":
            from bench.mariadb.da_saver import MariaDBSaver
            async with MariaDBSaver() as s:
                await load_state(sid, s, snapshot_frequency=sf)
            load_s = time.perf_counter() - t0
            t_resume = time.monotonic()
            await run_side("da", n, out, "restore", sid=sid, prompt=CONTINUE, resume=True, snapshot_frequency=sf)
        elif side == "sdk":
            from bench.mariadb.sdk_store import MariaDBStepStore
            root = r1["run"].config_dir.parent
            root.rename(root.with_name(root.name + ".orig"))
            (root / "config").mkdir(parents=True)
            (root / "cwd").mkdir()
            st = MariaDBStepStore()
            await st._load_by_session(r1["session_id"])
            await st.close()
            load_s = time.perf_counter() - t0
            t_resume = time.monotonic()
            await run_side("sdk", n, out, "restore", sid=r1["session_id"], prompt=CONTINUE, resume=True, home=root)
        elif side == "oai":
            # no local state either: a fresh subprocess reads the session items from the DB
            ld = out / f"oai_load_{n}.json"
            env = {k: v for k, v in os.environ.items() if k != "VIRTUAL_ENV"} | {"PYTHONPATH": str(ROOT)}
            subprocess.run(["uv", "run", "--project", str(OAI_PROJECT), "python", "-m", "bench.oai.agent", "load",
                            "--sid", sid, "--database", conn.DATABASE, "--stats", str(ld)], cwd=ROOT, env=env,
                           check=True)
            info = orjson.loads(ld.read_bytes())
            res["items_loaded"] = info["items"]
            load_s = info["load_s"]  # measured inside the process, like the other harnesses (no startup)
            t_resume = time.monotonic()
            await run_side("oai", n, out, "restore", sid=sid, prompt=CONTINUE, resume=True)
        elif side == "adk":
            # ADK keeps no local state: a new process with a new engine reads the session from the DB
            from bench.adk.agent import APP, USER
            from bench.mariadb.adk_store import AdkMariaStore
            st = AdkMariaStore()
            sess = await st.service.get_session(app_name=APP, user_id=USER, session_id=sid)
            res["events_loaded"] = len(sess.events) if sess else 0
            await st.close()
            load_s = time.perf_counter() - t0
            t_resume = time.monotonic()
            await run_side("adk", n, out, "restore", sid=sid, prompt=CONTINUE, resume=True)
        else:
            from bench.mariadb.dsh_mirror import DshMariaMirror
            home = r1["run"].home
            home.rename(home.with_name(home.name + ".orig"))
            m = DshMariaMirror()
            m.load_header(sid)
            m.load(sid)
            load_s = time.perf_counter() - t0
            t_resume = time.monotonic()
            r2 = await run_side("dsh", n, out, "restore", sid=sid, prompt=CONTINUE, resume=True)
            res["restore_prep_s"] = r2["restore"]["total_s"]
        llm = procs.llm_log()
        pre, post = llm[n_before - 1].get("history_results") or {}, llm[n_before].get("history_results") or {}
        changed = [k for k in pre if k not in post or pre[k][:2] != post[k][:2]]
        fresh, resumed = _ttfr(llm, t_part1), _ttfr(llm, t_resume, n_before)
        kinds = [x["kind"] for x in llm]
        res.update(load_s=round(load_s, 3), ttfr_fresh_s=fresh, ttfr_resume_s=resumed,
                   restore_overhead_s=round(resumed - fresh, 3) if fresh is not None and resumed is not None else None,
                   context_restored=bool(pre) and not changed, results_before=len(pre), results_after=len(post),
                   completed=kinds.count("tool_use") == n + 1 and kinds[-1] == "final_text")
    except Exception as e:
        error = f"{type(e).__name__}: {str(e)[:400]}"
    res["error"] = error
    return res


# ---------------------------------------------------------------- part: crash

async def crash_worker(side: str, out: Path, database: str) -> None:
    conn.use_database(database)
    home_file = out / f"fair_crash_{side}.home"
    if side == "sdk":
        from bench.sdk.agent import new_run
        run = new_run(out)
        home_file.write_text(str(run.config_dir.parent))
        await run_side("sdk", 0, out, "crash", sid="", home=run.config_dir.parent)
    else:
        await run_side(side, 0, out, "crash", sid=f"fair-crash-{side}")


async def crash_resume(side: str, out: Path, database: str) -> dict[str, Any]:
    conn.use_database(database)
    if side == "da":
        from bench.da.agent import run_conversation
        from bench.mariadb.da_saver import MariaDBSaver
        async with MariaDBSaver() as s:
            await run_conversation("fair-crash-da", checkpointer=s, resume=True, mcp_url=procs.PROXY_MCP_URL)
            await s.aflush()
        return {"how": "LangGraph resume from the last checkpoint"}
    if side == "sdk":
        root = Path((out / "fair_crash_sdk.home").read_text())
        c = conn.connect()
        with c.cursor() as cur:
            cur.execute("SELECT DISTINCT session_id FROM sdk_session_entry")
            sids = [r[0] for r in cur.fetchall()]
        c.close()
        root.rename(root.with_name(root.name + ".orig"))
        (root / "config").mkdir(parents=True)
        (root / "cwd").mkdir()
        await run_side("sdk", 0, out, "crash", sid=sids[0], prompt=CONTINUE, resume=True, home=root)
        return {"how": "SDK SessionStore resume + continue"}
    if side == "oai":
        await run_side("oai", 0, out, "crash", sid="fair-crash-oai", prompt=CONTINUE, resume=True)
        return {"how": "SQLAlchemySession items from MariaDB + Runner.run(continue prompt)"}
    if side == "adk":
        r = await run_side("adk", 0, out, "crash", sid="fair-crash-adk", resume=True, resume_invocation=True)
        return {"how": "ADK resumability: run_async(invocation_id=<last>) from the DB", "adk": r["adk"]}
    await run_side("dsh", 0, out, "crash", sid="fair-crash-dsh", prompt=CONTINUE, resume=True)
    return {"how": "log rebuilt from MariaDB + resume_session + continue"}


async def part_crash(side: str, n: int, k: int, out: Path) -> dict[str, Any]:
    database = "fair_crash"
    conn.use_database(database)
    mdb.reset(TABLES[side])
    _prefix("crash", side)
    procs.start_run(f"fair_crash_{side}", n, DIST, DEFAULT_SEED, out, retry_errors=True)
    procs.mcp_hang(k)
    env = {**os.environ, "PYTHONPATH": str(ROOT)}
    p = subprocess.Popen([sys.executable, "-m", "bench.exp_fair", "_worker", side, str(out), database], cwd=ROOT,
                         env=env, start_new_session=True,
                         stdout=(out / f"fair_crash_{side}.worker.log").open("wb"), stderr=subprocess.STDOUT)
    res: dict[str, Any] = {"side": side, "n": n, "k": k}
    try:
        deadline = time.time() + 900
        while not any(x.get("hung") for x in procs.mcp_log()):
            if p.poll() is not None:
                raise RuntimeError(f"worker exited early ({p.returncode})")
            if time.time() > deadline:
                raise TimeoutError("hung call never reached")
            await asyncio.sleep(0.02)
        t_kill = time.time()
        # recovery is timed on CLOCK_MONOTONIC (system-wide on Linux, never steps back): the wall clock on
        # this WSL2 host stepped back by 0.1-0.45 s several times during runs (found 2026-11-28)
        m_kill = time.monotonic()
        os.killpg(p.pid, signal.SIGKILL)
        p.wait()
        procs.mcp_hang(None)
        info_path = out / f"fair_crash_{side}.resume.json"
        rp = subprocess.run([sys.executable, "-m", "bench.exp_fair", "_resume", side, str(out), database,
                             str(info_path)], cwd=ROOT, env=env, timeout=1800,
                            stdout=(out / f"fair_crash_{side}.resume.log").open("wb"), stderr=subprocess.STDOUT)
        if rp.returncode != 0:
            raise RuntimeError(f"resume failed ({rp.returncode}), see fair_crash_{side}.resume.log")
        llm, mcp = procs.llm_log(), procs.mcp_log()
        calls = [x for x in mcp if x["tool"] == "query_wafer"]
        per = Counter(x["wafer_id"] for x in calls)
        model = [x for x in llm if x["kind"] in ("tool_use", "final_text")]
        after = [x["mono"] for x in llm if x["mono"] > m_kill and x["kind"] != "count_tokens"]
        # first sign of life after the kill: an LLM request, or (ADK resumability) a re-executed tool call
        acts = sorted(after + [x["mono"] for x in calls if x["mono"] > m_kill])
        res.update(t_kill=t_kill, error=None, redone_calls=sum(v - 1 for v in per.values()),
                   redone_steps=sorted(int(w.split("-")[1]) for w, v in per.items() if v > 1),
                   extra_llm=len(model) - (n + 1), recovery_s=round(after[0] - m_kill, 3) if after else None,
                   first_activity_s=round(acts[0] - m_kill, 3) if acts else None, clock="monotonic",
                   all_steps_served=len({x["wafer_id"] for x in calls if not x.get("hung")}) == n,
                   finished=bool(model) and model[-1]["kind"] == "final_text")
    except Exception as e:
        res["error"] = f"{type(e).__name__}: {str(e)[:400]}"
        if p.poll() is None:
            os.killpg(p.pid, signal.SIGKILL)
        procs.mcp_hang(None)
    return res


# ---------------------------------------------------------------- main

async def main() -> None:
    if len(sys.argv) > 1 and sys.argv[1] == "_worker":
        await crash_worker(sys.argv[2], Path(sys.argv[3]), sys.argv[4])
        return
    if len(sys.argv) > 1 and sys.argv[1] == "_resume":
        info = await crash_resume(sys.argv[2], Path(sys.argv[3]), sys.argv[4])
        Path(sys.argv[5]).write_bytes(dumps(info))
        return
    ap = argparse.ArgumentParser()
    ap.add_argument("--parts", default="run,restore,crash,limits")
    ap.add_argument("--n", type=int, default=100)
    ap.add_argument("--restore-ns", default="10,100,300")
    ap.add_argument("--k", type=int, default=50)
    ap.add_argument("--native-dists", default="fixed-0.8mb:100,huge-only:10",
                    help="no-offload runs as dist:n pairs")
    ap.add_argument("--sides", default="da,sdk,dsh,adk,oai")
    ap.add_argument("--out", default="results/exp_fair")
    a = ap.parse_args()
    out = Path(a.out).resolve()
    out.mkdir(parents=True, exist_ok=True)
    parts, sides = a.parts.split(","), a.sides.split(",")
    with procs.fake_servers(out):
        if "run" in parts:
            for side in sides:
                r = await part_run(side, a.n, out)
                (out / f"run_{side}.json").write_bytes(dumps(r))
                print("run", side, {k: r[k] for k in ("error", "completed", "elapsed_s", "write_calls",
                                                      "write_peak_bytes", "write_total_bytes")}, flush=True)
        if "restore" in parts:
            rows = []
            for n in map(int, a.restore_ns.split(",")):
                for name in ("da", "da-nosnap", "sdk", "dsh", "adk", "oai"):
                    if name.split("-")[0] not in sides:
                        continue
                    r = await part_restore(name, n, out)
                    rows.append(r)
                    print("restore", r, flush=True)
                    (out / "restore.json").write_bytes(dumps(rows))
        if "crash" in parts:
            rows = []
            for side in sides:
                r = await part_crash(side, a.n, a.k, out)
                rows.append(r)
                print("crash", r, flush=True)
                (out / "crash.json").write_bytes(dumps(rows))
        if "native" in parts:  # every side without offload, at --n (0.8 MB) and with huge results
            for dist, n in [(d, int(c)) for d, c in (x.split(":") for x in a.native_dists.split(","))]:
                for side in sides:
                    for mt in (("TEXT", "LONGTEXT") if side == "oai" else ("TEXT",)):
                        name = side if mt == "TEXT" else f"{side}-longtext"
                        r = await part_run(side, n, out, native=True, dist=dist, message_type=mt)
                        (out / f"native_{dist}_{name}.json").write_bytes(dumps(r))
                        print("native", dist, name, {k: r[k] for k in ("error", "completed", "tool_calls", "write_calls",
                              "write_peak_bytes", "max_single_value_bytes", "write_total_bytes")}, flush=True)
        if "limits" in parts and "da" in sides:
            r = await part_run("da", a.n, out, native=True)
            (out / "limits_da_native.json").write_bytes(dumps(r))
            print("limits da-native", {k: r[k] for k in ("error", "completed", "write_calls", "write_peak_bytes",
                                                         "max_single_value_bytes")}, flush=True)


if __name__ == "__main__":
    asyncio.run(main())
