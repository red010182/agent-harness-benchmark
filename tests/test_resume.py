"""Resume from the DB on a fresh machine: DA / SDK / DSH x base / offload (bench.exp_resume).

Each case: N1 calls -> local state moved away -> restore from PG (+MinIO) -> N2 more calls.
The first request after the resume must show the model every earlier tool result unchanged
(size + CRC32 of canonical JSON), and all N1+N2 calls must complete. Uses PG schemas
resume_base / resume_offload, so experiment data stays viewable."""

from __future__ import annotations

import glob
import os
from pathlib import Path

import pytest

from bench import exp_resume
from bench.common import procs

OUT = Path("results/test_resume")
N1, N2 = 3, 2


@pytest.fixture(scope="module")
def servers():
    OUT.mkdir(parents=True, exist_ok=True)
    with procs.fake_servers(OUT):
        yield OUT


@pytest.mark.parametrize("variant", ["base", "offload"])
@pytest.mark.parametrize("side", ["da", "sdk", "dsh"])
async def test_resume_from_db(servers, side, variant):
    r = await exp_resume.run_case(side, variant, N1, N2, servers)
    assert r["error"] is None, r["error"]
    assert r["script"]["completed"] and r["script"]["tool_calls"] == N1 + N2 and not r["script"]["errors_at"]
    c = r["context"]
    assert c["context_restored"], c
    assert c["results_before"] == N1
    if side == "sdk":
        assert r["resumed_session_id"] == r["session_id"]
    if side == "sdk" and variant == "base":
        # the tool-results cache rebuilt from sdk_tool_result is byte-identical to the original
        orig = r["orig_dir"]
        files = sorted(glob.glob(orig + "/config/projects/*/*/tool-results/*"))
        assert len(files) == N1
        for f in files:
            g = f.replace(orig, orig.removesuffix(".orig"))
            assert os.path.exists(g) and Path(f).read_bytes() == Path(g).read_bytes()
