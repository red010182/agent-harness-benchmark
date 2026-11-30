"""Python sandbox for the analysis-report tasks (user decision 2026-11-28: a fresh process per call,
files in the workspace persist for the run).

One container per run (image bench-sandbox:1, docker/sandbox/Dockerfile):
  --network none, --read-only root fs (+ tmpfs /tmp), 2 CPUs, 2 GB RAM, 256 pids,
  runs as the host user, only the run's workspace mounted at /work.
Each run_python call writes the code to /work/.cells/NNN.py and runs `timeout <s> python` on it.
"""

from __future__ import annotations

import os
import subprocess
import uuid
from pathlib import Path

IMAGE = "bench-sandbox:1"
CALL_TIMEOUT_S = 120
OUTPUT_LIMIT = 20_000


class Sandbox:
    def __init__(self, workdir: Path, name: str | None = None) -> None:
        self.workdir = workdir.resolve()
        self.name = name or f"shop-sbx-{uuid.uuid4().hex[:10]}"
        self.n = 0

    def start(self) -> None:
        (self.workdir / "out").mkdir(parents=True, exist_ok=True)
        (self.workdir / ".cells").mkdir(exist_ok=True)
        subprocess.run(
            ["docker", "run", "-d", "--rm", "--name", self.name, "--network", "none", "--read-only",
             "--tmpfs", "/tmp:size=256m", "--cpus", "2", "--memory", "2g", "--pids-limit", "256",
             "--user", f"{os.getuid()}:{os.getgid()}", "-v", f"{self.workdir}:/work", "-w", "/work",
             IMAGE, "sleep", "infinity"], check=True, capture_output=True)

    def stop(self) -> None:
        subprocess.run(["docker", "rm", "-f", self.name], capture_output=True)

    def run(self, code: str, timeout_s: int = CALL_TIMEOUT_S) -> dict:
        self.n += 1
        rel = f".cells/{self.n:03d}.py"
        (self.workdir / rel).write_text(code, encoding="utf-8")
        timeout_s = max(1, min(int(timeout_s), CALL_TIMEOUT_S))
        try:
            p = subprocess.run(["docker", "exec", self.name, "timeout", str(timeout_s), "python", rel],
                               capture_output=True, text=True, timeout=timeout_s + 15)
            code_rc, out, err = p.returncode, p.stdout, p.stderr
        except subprocess.TimeoutExpired:
            code_rc, out, err = 124, "", "timed out"
        if code_rc == 124:
            err = (err + f"\n[killed: exceeded {timeout_s}s]").strip()
        return {"exit_code": code_rc, "stdout": _cut(out), "stderr": _cut(err)}

    def resolve(self, path: str) -> Path:
        """A path inside the workspace (relative, or absolute under /work); refuses anything outside it."""
        p = path.removeprefix("/work/").lstrip("/") if path.startswith("/work") else path
        full = (self.workdir / p).resolve()
        if full != self.workdir and self.workdir not in full.parents:
            raise ValueError(f"path outside the workspace: {path}")
        return full

    def list_files(self) -> list[dict]:
        out = []
        for f in sorted(self.workdir.rglob("*")):
            if f.is_file() and ".cells" not in f.parts:
                out.append({"path": "/work/" + str(f.relative_to(self.workdir)), "bytes": f.stat().st_size})
        return out


def _cut(s: str) -> str:
    return s if len(s) <= OUTPUT_LIMIT else s[:OUTPUT_LIMIT] + f"\n[... truncated, {len(s)} chars total]"
