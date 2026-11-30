"""N MCP calls x 0.8 MB: both sides finish, and the DB metrics are collected and self-consistent.

Slow at N=100; set EXP08_N to change (default 100). Results land in results/exp_08mb/{da,sdk,dsh}.json.
Run: uv run pytest tests/test_exp_08mb.py -s
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from bench import exp_08mb
from bench.common import dbmetrics as db
from bench.common import procs

N = int(os.environ.get("EXP08_N", "100"))
OUT = Path("results/exp_08mb")


@pytest.fixture(scope="module")
def results():
    OUT.mkdir(parents=True, exist_ok=True)
    res = {}
    with procs.fake_servers(OUT):
        import asyncio
        for side, fn in (("da", exp_08mb.run_da), ("sdk", exp_08mb.run_sdk), ("dsh", exp_08mb.run_dsh)):
            r = asyncio.run(fn(N, OUT))
            (OUT / f"{side}.json").write_bytes(db.dumps(r))
            res[side] = r
    exp_08mb.print_summary(res)
    return res


@pytest.mark.parametrize("side", ["da", "sdk", "dsh"])
def test_all_calls_completed(results, side):
    r = results[side]
    assert r["error"] is None, r["error"]
    s = r["script"]
    assert s["tool_calls"] == N and s["mcp_bytes_each"] == [800_000]
    assert s["completed"], s


@pytest.mark.parametrize("side", ["da", "sdk", "dsh"])
def test_metrics_consistent(results, side):
    r = results[side]
    assert r["wal_bytes"] > 0 and r["write_total_bytes"] > 0
    assert r["max_single_value_bytes"] <= r["write_peak_per_call_bytes"] <= r["write_total_bytes"]


def test_da_final_state_holds_all_results(results):
    # deepagents default eviction keeps every 0.8 MB result in the `files` channel
    assert results["da"]["final_state_bytes_by_channel"]["files"] >= N * 800_000


def test_dsh_keeps_results_off_disk(results):
    # DSH-base: no spill file on local disk; every full result went to MinIO, the log holds references
    files = results["dsh"]["local_disk"]["files"]
    assert not [f for f in files if "spill" in f or f.endswith(".txt")], files
    assert results["dsh"]["minio"]["objects"] == N and results["dsh"]["minio"]["bytes"] == N * 800_000
    assert results["dsh"]["entry_bytes_by_type"]["tool/result"]["max"] < 4_000
