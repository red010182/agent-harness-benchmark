"""Run the task x harness x repetition matrix (plan: docs/intelligence_benchmark_plan.md).

For each run: a fresh shop environment (database copy, MCP server, workspace, sandbox when needed),
then every user turn in a fresh harness process (bench/intel/turn.py, OAI: bench/intel/oai_turn.py)
under a wall-clock limit, then the task's checker. One JSON line per run in results/intel/<tag>/results.jsonl;
runs already there are skipped, so an interrupted matrix continues where it stopped.

    uv run python -m bench.intel.runner --tag phase0 --tasks t06 --sides da,sdk,dsh,adk,oai --reps 1
"""

from __future__ import annotations

import argparse
import os
import signal
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import httpx
import orjson

from bench.intel.prompts import TURN_TIMEOUT_S
from bench.shop.env import RunEnv
from bench.shop.tasks import TASKS, Outcome, Task, ask_user_config

ROOT = Path(__file__).resolve().parents[2]
RESULTS = ROOT / "results" / "intel"
SIDES = ["da", "sdk", "dsh", "adk", "oai"]
GATEWAY_PORT = 18100
GATEWAY = f"http://127.0.0.1:{GATEWAY_PORT}"
OAI_PROJECT = ROOT / "envs" / "openai_agents"


def ensure_gateway() -> subprocess.Popen | None:
    try:
        if httpx.get(f"{GATEWAY}/_status", timeout=2).status_code == 200:
            return None
    except httpx.HTTPError:
        pass
    RESULTS.mkdir(parents=True, exist_ok=True)
    p = subprocess.Popen([sys.executable, "-m", "bench.intel.gateway", "--port", str(GATEWAY_PORT)], cwd=ROOT,
                         env={**os.environ, "PYTHONPATH": str(ROOT)},
                         stdout=open(RESULTS / "gateway.log", "ab"), stderr=subprocess.STDOUT)
    for _ in range(100):
        try:
            if httpx.get(f"{GATEWAY}/_status", timeout=1).status_code == 200:
                return p
        except httpx.HTTPError:
            time.sleep(0.1)
    raise RuntimeError("gateway did not start (results/intel/gateway.log)")


def gateway_total() -> float:
    return httpx.get(f"{GATEWAY}/_status", timeout=5).json()["total_usd"]


def run_turn(side: str, env: RunEnv, layer: str, turn: int, prompt: str) -> dict[str, Any]:
    d = env.dir
    pf, out = d / f"prompt_turn{turn}.txt", d / f"turn{turn}.json"
    pf.write_text(prompt, encoding="utf-8")
    args = ["--run-id", env.run_id, "--run-dir", str(d), "--mcp-url", env.mcp_url, "--gateway", GATEWAY,
            "--layer", layer, "--turn", str(turn), "--prompt-file", str(pf), "--out", str(out)]
    if side == "oai":
        cmd = ["uv", "run", "--project", str(OAI_PROJECT), "python", "-m", "bench.intel.oai_turn", *args]
        penv = {k: v for k, v in os.environ.items() if k != "VIRTUAL_ENV"}
    else:
        cmd = [sys.executable, "-m", "bench.intel.turn", "--side", side, *args]
        penv = dict(os.environ)
    penv["PYTHONPATH"] = str(ROOT)
    t0 = time.monotonic()
    with open(d / f"turn{turn}.log", "ab") as log:
        p = subprocess.Popen(cmd, cwd=ROOT, env=penv, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            p.wait(TURN_TIMEOUT_S)
        except subprocess.TimeoutExpired:
            os.killpg(p.pid, signal.SIGKILL)
            p.wait()
            return {"turn": turn, "error": f"timeout after {TURN_TIMEOUT_S}s", "final_text": "",
                    "elapsed_s": round(time.monotonic() - t0, 2), "timeout": True}
    if not out.exists():
        return {"turn": turn, "error": f"no result file (exit {p.returncode})", "final_text": "",
                "elapsed_s": round(time.monotonic() - t0, 2)}
    return orjson.loads(out.read_bytes())


def llm_usage(run_id: str, since: float = 0.0) -> dict[str, Any]:
    """Ledger lines of this run id written after `since` (wall clock): a rerun reuses the run id."""
    led = RESULTS / "ledger.jsonl"
    recs = [r for r in (orjson.loads(x) for x in led.read_bytes().splitlines() if x.strip()) if r["run"] == run_id and r.get("ts", 0) >= since] \
        if led.exists() else []
    return {"requests": len(recs), "prompt_tokens": sum(r.get("prompt_tokens", 0) for r in recs),
            "out_tokens": sum(r.get("out_tokens", 0) for r in recs),
            "reasoning_tokens": sum(r.get("reasoning_tokens", 0) for r in recs),
            "cost_usd": round(sum(r.get("cost_usd", 0) for r in recs), 6),
            "retries": sum(r.get("retries", 0) for r in recs),
            "errors": sum(1 for r in recs if r.get("status") != 200),
            "max_req_bytes": max((r.get("req_bytes", 0) for r in recs), default=0)}


CLEAR = {  # a rerun of the same run id must not continue an old conversation stored in the harness DB
    "da": ("intel_da", ["DELETE FROM checkpoint_writes WHERE thread_id=%s", "DELETE FROM checkpoint_blobs WHERE thread_id=%s",
                        "DELETE FROM checkpoints WHERE thread_id=%s"]),
    "dsh": ("intel_dsh", ["DELETE FROM dsh_session_event WHERE session_id=%s",
                          "DELETE FROM dsh_session_header WHERE session_id=%s"]),
    "adk": ("intel_adk", ["DELETE FROM sessions WHERE app_name='intel_adk' AND id=%s"]),   # events cascade
    "oai": ("intel_oai", ["DELETE FROM agent_sessions WHERE session_id=%s"]),               # messages cascade
    "sdk": ("intel_sdk", []),   # every run gets a new CLI session id
}


def clear_harness_state(side: str, run_id: str) -> None:
    from bench.mariadb import conn
    db, stmts = CLEAR[side]
    c = conn.connect(db)
    try:
        with c.cursor() as cur:
            for st in stmts:
                cur.execute(st, (run_id,))
    finally:
        c.close()


def run_one(task: Task, side: str, layer: str, rep: int, tag: str) -> dict[str, Any]:
    run_id = f"{tag}-{layer}-{task.id[:3]}-{side}-{rep}"
    clear_harness_state(side, run_id)
    env = RunEnv(run_id, faults=task.faults, ask_user=ask_user_config(task), sandbox=task.sandbox,
                 runs_dir=RESULTS / tag / "runs")
    t0, wall0 = time.monotonic(), time.time() - 5     # wall clock: ledger lines carry time.time()
    turns: list[dict[str, Any]] = []
    rec: dict[str, Any] = {"run_id": run_id, "task": task.id, "category": task.category, "side": side,
                           "layer": layer, "rep": rep}
    try:
        with env:
            for i, prompt in enumerate(task.turns):
                r = run_turn(side, env, layer, i, prompt)
                turns.append({k: v for k, v in r.items() if k != "traceback"})
                if r.get("error"):
                    break
            calls = env.calls()
            res = task.check(Outcome(turns[-1].get("final_text") or "", env.database, calls, env.workdir))
        rec.update(passed=res.passed, valid=res.valid, details=res.details,
                   tool_calls=len(calls), tool_errors=sum(1 for c in calls if not c.get("ok")))
    except Exception as e:  # noqa: BLE001
        rec.update(passed=False, valid=False, details={}, infra_error=f"{type(e).__name__}: {e}")
    finally:
        try:
            env.drop_db()
        except Exception:  # noqa: BLE001
            pass
    rec.update(turns=turns, error=next((t["error"] for t in turns if t.get("error")), None),
               elapsed_s=round(time.monotonic() - t0, 2), llm=llm_usage(run_id, wall0))
    return rec


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", required=True)
    ap.add_argument("--tasks", default="all", help="comma-separated task id prefixes (t01,...) or 'all'")
    ap.add_argument("--sides", default=",".join(SIDES))
    ap.add_argument("--layer", choices=["A", "B"], default="A")
    ap.add_argument("--reps", type=int, default=1)
    ap.add_argument("--jobs", type=int, default=1)
    a = ap.parse_args()
    tasks = TASKS if a.tasks == "all" else [t for t in TASKS if any(t.id.startswith(p) for p in a.tasks.split(","))]
    out_dir = RESULTS / a.tag
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / "results.jsonl"
    done = {orjson.loads(x)["run_id"] for x in out.read_bytes().splitlines() if x.strip()} if out.exists() else set()
    jobs = [(t, s, r) for r in range(a.reps) for t in tasks for s in a.sides.split(",")
            if f"{a.tag}-{a.layer}-{t.id[:3]}-{s}-{r}" not in done]
    gw = ensure_gateway()
    print(f"{len(jobs)} runs to do ({len(done)} already done); spent so far ${gateway_total():.4f}", flush=True)
    try:
        with ThreadPoolExecutor(max_workers=a.jobs) as ex:
            for rec in ex.map(lambda j: run_one(j[0], j[1], a.layer, j[2], a.tag), jobs):
                with out.open("ab") as f:
                    f.write(orjson.dumps(rec, default=str) + b"\n")
                print(f"{rec['run_id']:40} passed={rec['passed']!s:5} valid={rec.get('valid')!s:5} "
                      f"err={(rec.get('error') or rec.get('infra_error') or '')[:60]!r} "
                      f"calls={rec.get('tool_calls')} llm={rec['llm']['requests']} ${rec['llm']['cost_usd']:.4f} "
                      f"{rec['elapsed_s']}s", flush=True)
    finally:
        print(f"total spent ${gateway_total():.4f}", flush=True)
        if gw:
            gw.terminate()


if __name__ == "__main__":
    main()
