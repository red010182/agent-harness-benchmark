"""How much does DA's snapshot buy at restore time? (user question 2026-11-26)

Runs bench.exp_resume cases at several N and reports, per harness and variant:
  load_s              reading the persisted state from PG
                       DA: graph aget_state (snapshot + replay of DeltaChannel writes)
                       SDK: all transcript rows of the session; DSH: header + all event rows
  restore_overhead_s  time to the first model request after a fresh-machine resume minus the time to
                       the first request of a fresh session (removes process/CLI start-up cost)
DA runs twice: deepagents default snapshot_frequency=50, and with snapshots off (NO_SNAPSHOT) so the
whole history is replayed from deltas, the same "no snapshot" situation SDK and DSH are in.

Usage: python -m bench.exp_restore [--ns 10,100,300] [--variants base,offload]
"""

from __future__ import annotations

import argparse
import asyncio
from pathlib import Path

from bench import exp_resume
from bench.common import dbmetrics as db
from bench.common import procs
from bench.da.agent import NO_SNAPSHOT

SIDES = [("da-snap50", "da", None), ("da-nosnap", "da", NO_SNAPSHOT), ("sdk", "sdk", None), ("dsh", "dsh", None)]


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--ns", default="10,100,300")
    ap.add_argument("--n2", type=int, default=1)
    ap.add_argument("--variants", default="base,offload")
    ap.add_argument("--sides", default=",".join(s for s, _, _ in SIDES))
    ap.add_argument("--out", default="results/exp_restore")
    a = ap.parse_args()
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    rows = []
    wanted = set(a.sides.split(","))
    with procs.fake_servers(out):
        for variant in a.variants.split(","):
            for n in map(int, a.ns.split(",")):
                for name, side, sf in SIDES:
                    if name not in wanted:
                        continue
                    r = await exp_resume.run_case(side, variant, n, a.n2, out, snapshot_frequency=sf)
                    row = {"variant": variant, "n": n, "harness": name, "error": r["error"],
                           "ok": bool(r.get("context", {}).get("context_restored")) and r["script"]["completed"],
                           "load_s": r.get("load_s"), "restore_prep_s": (r.get("restore") or {}).get("total_s"),
                           "ttfr_fresh_s": r.get("ttfr_fresh_s"), "ttfr_resume_s": r.get("ttfr_resume_s"),
                           "restore_overhead_s": r.get("restore_overhead_s")}
                    rows.append(row)
                    print(row, flush=True)
                    (out / "rows.json").write_bytes(db.dumps(rows))


if __name__ == "__main__":
    asyncio.run(main())
