"""Shared benchmark parameters. Both harnesses import from here so they see identical settings."""

from __future__ import annotations

import os
import random

KiB = 1024
MiB = 1024 * 1024

# size_class -> (min_bytes, max_bytes) of the query_wafer JSON payload.
SIZE_CLASSES: dict[str, tuple[int, int]] = {
    "tiny": (2 * KiB, 30 * KiB),
    "medium": (512 * KiB, 1 * MiB),
    "large": (1 * MiB, 8 * MiB),
    "huge": (8 * MiB, 20 * MiB),
    "fixed800k": (800_000, 800_000),  # exactly 0.8 MB (decimal), for the fixed-size experiment
    "fixed70m": (70_000_000, 70_000_000),  # one result above MariaDB's 64 MiB packet limit (2026-11-27)
}

# distribution name -> {size_class: weight}
DISTRIBUTIONS: dict[str, dict[str, float]] = {
    "small": {"tiny": 1.0},
    "realistic": {"tiny": 0.2, "medium": 0.2, "large": 0.5, "huge": 0.1},
    "huge-only": {"huge": 1.0},
    "fixed-0.8mb": {"fixed800k": 1.0},
    "fixed-70mb": {"fixed70m": 1.0},
}

PG_DSN = os.environ.get("BENCH_PG_DSN", "postgresql://bench:bench@127.0.0.1:55432/bench")

DEFAULT_SEED = 20261123

# The fake model id both sides send. Same id on both sides keeps any
# model-profile-driven behavior (context window, summarization trigger) aligned.
FAKE_MODEL = os.environ.get("BENCH_MODEL", "claude-sonnet-5-5")

FAKE_LLM_HOST = os.environ.get("FAKE_LLM_HOST", "127.0.0.1")
FAKE_LLM_PORT = int(os.environ.get("FAKE_LLM_PORT", "18080"))
FAKE_LLM_URL = f"http://{FAKE_LLM_HOST}:{FAKE_LLM_PORT}"
FAKE_API_KEY = "sk-ant-fake-benchmark-key"

# Real API rejects prompts above the model window; Claude Code compacts only on that error.
MAX_CONTEXT_TOKENS = int(os.environ.get("BENCH_MAX_CONTEXT_TOKENS", "1000000"))

TOOL_NAME = "query_wafer"


def script_step(seed: int, distribution: str, step: int) -> dict[str, str]:
    """Deterministic tool arguments for step `step` (0-based) of a run."""
    rng = random.Random(f"{seed}:{distribution}:{step}")
    weights = DISTRIBUTIONS[distribution]
    classes = list(weights)
    size_class = rng.choices(classes, weights=[weights[c] for c in classes], k=1)[0]
    return {"wafer_id": f"W{seed % 100000:05d}-{step:05d}", "size_class": size_class}
