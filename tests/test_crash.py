"""Crash mid-turn (SIGKILL inside tool call K+1), restore from the DB in a new process, finish.

Every harness must finish all N steps and redo far less than a whole-turn rerun (K+1 calls):
the hung call is always redone (its outcome is unknown); the SDK may redo a few more steps because
the CLI mirrors its transcript slightly behind the tool calls (measured, see results/exp_crash).
Uses PG schemas crash_base / crash_offload."""

from __future__ import annotations

from pathlib import Path

import pytest

from bench import exp_crash
from bench.common import procs

OUT = Path("results/test_crash").resolve()
N, K = 8, 4


@pytest.fixture(scope="module")
def servers():
    OUT.mkdir(parents=True, exist_ok=True)
    with procs.fake_servers(OUT):
        yield OUT


@pytest.mark.parametrize("variant", ["base", "offload"])
@pytest.mark.parametrize("side", ["da", "sdk", "dsh"])
async def test_crash_resume(servers, side, variant):
    r = await exp_crash.run_case(side, variant, N, K, servers)
    assert r["error"] is None, r["error"]
    assert r["finished"] and r["all_steps_served"], r
    assert K in r["redone_steps"]                  # the call that was in flight
    if side == "sdk":
        # the CLI mirrors its transcript a little behind the tool calls; with the fake LLM's
        # millisecond steps that lag spans a few steps (measured: 2 extra at N=8)
        assert 1 <= r["redone_calls"] <= K, r      # still less than a whole-turn rerun (K+1)
    else:
        assert r["redone_calls"] == 1, r           # only the call that was in flight
    assert r["recovery_s"] is not None
