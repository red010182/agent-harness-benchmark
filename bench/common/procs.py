"""Start/stop the shared fake servers as child processes (no pkill: keep handles)."""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path

import httpx

from bench.common.config import FAKE_LLM_PORT

FAKE_MCP_PORT = 18081
# Claude Code inline ceiling hint on query_wafer (_meta anthropic/maxResultSizeChars). The CLI caps it
# at 500_000; other harnesses ignore it. Decision 2026-11-26 (SDK option A): max inline for SDK-base.
FAB_MAX_RESULT_SIZE_CHARS = "500000"
FAKE_MCP_URL = f"http://127.0.0.1:{FAKE_MCP_PORT}/mcp"
PROXY_PORT = 18082
PROXY_MCP_URL = f"http://127.0.0.1:{PROXY_PORT}/mcp"  # offloading MCP proxy (SDK/DSH-offload)
OBJECTS_PORT = 18083
OBJECTS_MCP_URL = f"http://127.0.0.1:{OBJECTS_PORT}/mcp"  # read_object only (DSH-base spill to MinIO)
ROOT = Path(__file__).resolve().parents[2]


def _wait_port(port: int, timeout: float = 20.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.05)
    raise TimeoutError(f"port {port} did not open")


@contextmanager
def server(module: str, port: int, log_path: Path):
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("ab") as log:
        p = subprocess.Popen([sys.executable, "-m", module, "--port", str(port)], cwd=ROOT,
                             stdout=log, stderr=subprocess.STDOUT,
                             env={"FAB_MAX_RESULT_SIZE_CHARS": FAB_MAX_RESULT_SIZE_CHARS, **os.environ, "PYTHONPATH": str(ROOT)})
        try:
            _wait_port(port)
            yield p
        finally:
            p.terminate()
            try:
                p.wait(10)
            except subprocess.TimeoutExpired:
                p.kill()


@contextmanager
def fake_servers(log_dir: Path):
    with server("bench.fake_llm.server", FAKE_LLM_PORT, log_dir / "fake_llm.out") as llm, \
            server("bench.fake_mcp.server", FAKE_MCP_PORT, log_dir / "fake_mcp.out") as mcp, \
            server("bench.mcp_proxy.server", PROXY_PORT, log_dir / "mcp_proxy.out"), \
            server("bench.mcp_objects.server", OBJECTS_PORT, log_dir / "mcp_objects.out"):
        yield llm, mcp


def proxy_run(prefix: str) -> None:
    """Point the offloading proxy at this run's MinIO prefix."""
    httpx.post(f"http://127.0.0.1:{PROXY_PORT}/_admin/run", json={"prefix": prefix}).raise_for_status()


def proxy_stats() -> dict:
    return httpx.get(f"http://127.0.0.1:{PROXY_PORT}/_admin/stats").json()


def start_run(run_id: str, n: int, distribution: str, seed: int, results_dir: Path,
              max_context_tokens: int | None = None, record_history: bool = False,
              retry_errors: bool = False) -> None:
    """Reset both fake servers for a new run."""
    from bench.common.config import FAKE_LLM_URL
    cfg = {"run_id": run_id, "n": n, "distribution": distribution, "seed": seed,
           "log_dir": str(results_dir / "llm_requests")}
    if max_context_tokens is not None:
        cfg["max_context_tokens"] = max_context_tokens
    if record_history:
        cfg["record_history"] = True
    if retry_errors:
        cfg["retry_errors"] = True
    httpx.post(f"{FAKE_LLM_URL}/_admin/script", json=cfg).raise_for_status()
    httpx.post(f"http://127.0.0.1:{FAKE_MCP_PORT}/_admin/run",
               json={"run_id": run_id, "seed": seed, "log_dir": str(results_dir / "mcp_calls")}).raise_for_status()


def llm_log() -> list[dict]:
    from bench.common.config import FAKE_LLM_URL
    return httpx.get(f"{FAKE_LLM_URL}/_admin/log").json()


def mcp_log() -> list[dict]:
    return httpx.get(f"http://127.0.0.1:{FAKE_MCP_PORT}/_admin/log").json()


def extend_run(n: int) -> None:
    """Raise the fake LLM's tool-call target (continue after resume)."""
    from bench.common.config import FAKE_LLM_URL
    httpx.post(f"{FAKE_LLM_URL}/_admin/extend", json={"n": n}).raise_for_status()


def mcp_hang(at: int | None) -> None:
    """Make the fake MCP's `at`-th query_wafer call hang (None: clear and release)."""
    httpx.post(f"http://127.0.0.1:{FAKE_MCP_PORT}/_admin/hang", json={"at": at}).raise_for_status()
