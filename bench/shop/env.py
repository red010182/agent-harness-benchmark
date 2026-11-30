"""One isolated run environment: database copy + shop MCP server process + workspace (+ sandbox).

    with RunEnv("t01-oai-glm-1", task) as env:
        env.mcp_url          # give this to the harness
        ...                  # the harness runs
        env.calls()          # tool-call log
    # server stopped, sandbox removed; the database copy is kept until env.drop_db()
"""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import httpx
import orjson

from bench.common.offload import clear_prefix
from bench.shop import clone
from bench.shop.server import RunConfig

ROOT = Path(__file__).resolve().parents[2]
RUNS_DIR = ROOT / "results" / "intel" / "runs"


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class RunEnv:
    def __init__(self, run_id: str, faults: list[dict[str, Any]] | None = None,
                 ask_user: dict[str, Any] | None = None, sandbox: bool = False, runs_dir: Path = RUNS_DIR) -> None:
        self.run_id = run_id
        self.dir = runs_dir / run_id
        self.database = f"shop_run_{run_id.replace('-', '_')}"[:64]
        self.cfg = RunConfig(run_id=run_id, database=self.database, log_path=str(self.dir / "calls.jsonl"),
                             workdir=str(self.dir / "work"), faults=faults or [], ask_user=ask_user or {},
                             sandbox=sandbox)
        self.port = 0
        self.proc: subprocess.Popen | None = None

    @property
    def mcp_url(self) -> str:
        return f"http://127.0.0.1:{self.port}/mcp"

    @property
    def workdir(self) -> Path:
        return Path(self.cfg.workdir)

    def start(self) -> RunEnv:
        self.dir.mkdir(parents=True, exist_ok=True)
        self.workdir.mkdir(parents=True, exist_ok=True)
        clone.clone(self.database)
        clear_prefix(f"shop/{self.run_id}/")
        cfg_path = self.dir / "server.json"
        cfg_path.write_bytes(orjson.dumps(self.cfg.__dict__, option=orjson.OPT_INDENT_2))
        self.port = free_port()
        env = {**os.environ, "PYTHONPATH": str(ROOT)}
        self.proc = subprocess.Popen([sys.executable, "-m", "bench.shop.server", "--config", str(cfg_path),
                                      "--port", str(self.port)], cwd=ROOT, env=env,
                                     stdout=open(self.dir / "server.log", "ab"), stderr=subprocess.STDOUT)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"shop server exited: see {self.dir / 'server.log'}")
            try:
                if httpx.get(f"http://127.0.0.1:{self.port}/_admin/health", timeout=1).status_code == 200:
                    return self
            except httpx.HTTPError:
                pass
            time.sleep(0.1)
        raise RuntimeError("shop server did not start")

    def stop(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        if self.cfg.sandbox:
            subprocess.run(["docker", "rm", "-f", f"shop-sbx-{self.run_id}"], capture_output=True)

    def drop_db(self) -> None:
        """Remove the run's database copy and its offloaded objects (the call log and workspace stay)."""
        clone.drop(self.database)
        clear_prefix(f"shop/{self.run_id}/")

    def calls(self) -> list[dict[str, Any]]:
        p = Path(self.cfg.log_path)
        return [orjson.loads(x) for x in p.read_bytes().splitlines() if x.strip()] if p.exists() else []

    def __enter__(self) -> RunEnv:
        return self.start()

    def __exit__(self, *exc: Any) -> None:
        self.stop()
