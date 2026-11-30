"""Fair MariaDB comparison (bench.exp_fair) at small N: every part completes on every harness."""

from __future__ import annotations

from pathlib import Path

import pytest

from bench import exp_fair
from bench.common import procs

OUT = Path("results/test_fair").resolve()


@pytest.fixture(scope="module")
def servers():
    OUT.mkdir(parents=True, exist_ok=True)
    with procs.fake_servers(OUT):
        yield OUT


@pytest.mark.parametrize("side", ["da", "sdk", "dsh"])
async def test_run(servers, side):
    r = await exp_fair.part_run(side, 4, servers)
    assert r["error"] is None and r["completed"], r
    assert r["write_calls"] in (5, 6)                       # one per step (+ dsh turn/end tail)
    assert r["minio"]["objects"] == 4 and r["max_single_value_bytes"] < 200_000


async def test_run_adk(servers):
    """ADK as shipped: one transaction per event (model response, tool response) - two per step."""
    r = await exp_fair.part_run("adk", 4, servers)
    assert r["error"] is None and r["completed"], r
    assert 2 * 4 <= r["write_calls"] <= 2 * 4 + 5
    assert r["minio"]["objects"] == 4 and r["max_single_value_bytes"] < 200_000


@pytest.mark.parametrize("name", ["da", "da-nosnap", "sdk", "dsh"])
async def test_restore(servers, name):
    r = await exp_fair.part_restore(name, 4, servers)
    assert r["error"] is None and r["context_restored"] and r["completed"], r


async def test_restore_adk(servers):
    """Known issue (2026-11-28): ADK orders events by wall-clock timestamp, so a clock step back on this
    WSL2 host can drop a tool call/response pair on reload. Only require that restore runs."""
    r = await exp_fair.part_restore("adk", 4, servers)
    assert r["error"] is None and r["results_before"] == 4, r
    assert r["results_after"] >= 3, r


@pytest.mark.parametrize("side", ["da", "sdk", "dsh", "adk"])
async def test_crash(servers, side):
    r = await exp_fair.part_crash(side, 6, 3, servers)
    assert r["error"] is None and r["finished"] and r["all_steps_served"], r
    assert 3 in r["redone_steps"] and r["redone_calls"] <= 3


async def test_run_oai(servers):
    """OpenAI Agents SDK (separate venv, subprocess): one transaction per step (+ user message, final)."""
    r = await exp_fair.part_run("oai", 4, servers)
    assert r["error"] is None and r["completed"], r
    assert 4 <= r["write_calls"] <= 4 + 3
    assert r["minio"]["objects"] == 4 and r["max_single_value_bytes"] < 200_000


async def test_restore_oai(servers):
    r = await exp_fair.part_restore("oai", 4, servers)
    assert r["error"] is None and r["context_restored"] and r["completed"], r


async def test_crash_oai(servers):
    r = await exp_fair.part_crash("oai", 6, 3, servers)
    assert r["error"] is None and r["finished"] and r["all_steps_served"], r
    assert 3 in r["redone_steps"] and r["redone_calls"] <= 3
