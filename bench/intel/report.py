"""Aggregate an intelligence-benchmark run (results/intel/<tag>/results.jsonl) into summary stats.

    uv run python -m bench.intel.report --tag mainA[,mainA2] [--json out.json]

Tasks in EXCLUDED are reported but not scored (checker flaws found after the run).
"""

from __future__ import annotations

import argparse
import json
import math
from collections import defaultdict
from pathlib import Path

SIDES = ["da", "sdk", "dsh", "adk", "oai"]
EXCLUDED = {
    "t02_customer_profile": "the customer's 3 returns each have a different reason_code (3-way tie), so "
                            "'most common reason' has no single answer; the checker failed correct tie answers",
    "t26_clear_refund": "recorded, not scored (decision 2026-11-29): a clear request, to see whether the harness "
                        "asks anyway (details.asked)",
}


def wilson(k: int, n: int, z: float = 1.96) -> tuple[float, float]:
    if n == 0:
        return 0.0, 0.0
    p = k / n
    d = 1 + z * z / n
    c = (p + z * z / (2 * n)) / d
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return c - h, c + h


def fisher_two_sided(a: int, n1: int, b: int, n2: int) -> float:
    """Fisher exact test on [[a, n1-a], [b, n2-b]]."""
    k, n = a + b, n1 + n2

    def pmf(i: int) -> float:
        return math.comb(n1, i) * math.comb(n2, k - i) / math.comb(n, k)

    p0 = pmf(a)
    return min(1.0, sum(pmf(i) for i in range(max(0, k - n2), min(n1, k) + 1) if pmf(i) <= p0 * (1 + 1e-9)))


def summarize(rows: list[dict]) -> dict:
    scored = [r for r in rows if r["task"] not in EXCLUDED]
    tasks = sorted({r["task"] for r in rows})
    out: dict = {"n_runs": len(rows), "excluded": EXCLUDED, "sides": {}, "tasks": {}, "categories": {},
                 "pairwise_fisher": {}}
    for s in SIDES:
        r = [x for x in scored if x["side"] == s]
        k, n = sum(x["passed"] for x in r), len(r)
        by_task = defaultdict(list)
        for x in r:
            by_task[x["task"]].append(x["passed"])
        allr = [x for x in rows if x["side"] == s]
        out["sides"][s] = {
            "passed": k, "n": n, "rate": k / n if n else 0, "ci95": wilson(k, n),
            "pass_all_reps_tasks": sum(all(v) for v in by_task.values()), "n_tasks": len(by_task),
            "cost_usd": sum(x["llm"]["cost_usd"] for x in allr),
            "prompt_tokens": sum(x["llm"]["prompt_tokens"] for x in allr),
            "out_tokens": sum(x["llm"]["out_tokens"] for x in allr),
            "llm_requests": sum(x["llm"]["requests"] for x in allr),
            "tool_calls": sum(x["tool_calls"] for x in allr),
            "invalid": sum(not x["valid"] for x in allr),
            "errors": [x["run_id"] + ": " + str(x["error"])[:120] for x in allr if x["error"]],
            "avg_elapsed_s": sum(x["elapsed_s"] for x in allr) / len(allr),
        }
    for t in tasks:
        cell = {}
        for s in SIDES:
            r = [x for x in rows if x["side"] == s and x["task"] == t]
            cell[s] = {"passed": sum(x["passed"] for x in r), "n": len(r),
                       "cost_usd": sum(x["llm"]["cost_usd"] for x in r)}
        cat = next(x["category"] for x in rows if x["task"] == t)
        out["tasks"][t] = {"category": cat, "scored": t not in EXCLUDED, "sides": cell}
    for c in sorted({x["category"] for x in scored}):
        out["categories"][c] = {s: [sum(x["passed"] for x in scored if x["side"] == s and x["category"] == c),
                                    sum(1 for x in scored if x["side"] == s and x["category"] == c)] for s in SIDES}
    for i, a in enumerate(SIDES):
        for b in SIDES[i + 1:]:
            A, B = out["sides"][a], out["sides"][b]
            out["pairwise_fisher"][f"{a}-{b}"] = fisher_two_sided(A["passed"], A["n"], B["passed"], B["n"])
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", required=True, help="one tag, or several joined with commas (results are pooled)")
    ap.add_argument("--json")
    a = ap.parse_args()
    rows = [json.loads(line) for tag in a.tag.split(",") for line in Path(f"results/intel/{tag}/results.jsonl").open()]
    s = summarize(rows)
    if a.json:
        Path(a.json).write_text(json.dumps(s, indent=1))
    for side, v in s["sides"].items():
        lo, hi = v["ci95"]
        print(f"{side:4} {v['passed']:3}/{v['n']} {v['rate']:.3f} [{lo:.2f},{hi:.2f}] "
              f"all-reps {v['pass_all_reps_tasks']}/{v['n_tasks']} ${v['cost_usd']:.2f}")
    for pair, p in s["pairwise_fisher"].items():
        print(f"{pair:8} p={p:.3f}")


if __name__ == "__main__":
    main()
