"""Settings shared by the DAT workflows, activities and worker (no heavy imports: workflow-safe)."""

from __future__ import annotations

import os
from datetime import timedelta

from temporalio.common import RetryPolicy

TEMPORAL_ADDRESS = os.environ.get("BENCH_TEMPORAL_ADDRESS", "127.0.0.1:57233")
NAMESPACE = "default"
QUEUE_STEP = "dat-step"
QUEUE_RUN = "dat-run"
GRAPH_NAME = "dat"

# Retries are for a lost worker or a timeout only (PLAN.md phase 7): every exception raised by a node or a
# turn is turned into a non-retryable ApplicationError (bench.dat.graph.non_retryable), so only the fake LLM's
# own replies decide what the model sees, as for the other harnesses.
HEARTBEAT_S = float(os.environ.get("BENCH_DAT_HEARTBEAT_S", "10"))
HEARTBEAT_EVERY_S = 1.0
RETRY = RetryPolicy(initial_interval=timedelta(milliseconds=200), backoff_coefficient=1.0,
                    maximum_interval=timedelta(seconds=1), maximum_attempts=10)
ACTIVITY_OPTS = {"start_to_close_timeout": timedelta(minutes=30), "heartbeat_timeout": timedelta(seconds=HEARTBEAT_S),
                 "retry_policy": RETRY}
RECURSION_LIMIT = 10_000
