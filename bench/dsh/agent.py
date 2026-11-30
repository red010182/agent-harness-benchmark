"""DeepSeek Harness side: launch the bundled dsh runtime (LLM -> fake LLM, MCP -> fake MCP) and run once.

Composition = shipped `sdk` profile + one patch layer:
  - insert `dsh-mcp-client` (streamable HTTP) for the fake fab server
  - `session-log-deepseek` enabled: false -> no `dsh_session_log` upload in LLM requests
    (user decision 2026-11-26: it would send tool results to the
    model provider)
  - DSH-base: results above 20,000 tokens (like deepagents' eviction) go to MinIO through dsh's spill
    seam (our MinIO backend + reference-only policy, plugins/spill-minio); the model gets a 1,500-char
    preview and the s3:// locator, and reads back with the `objects` MCP server's read_object
    (user decision 2026-11-26)
  - DSH-offload: spill off; results are offloaded by the MCP proxy before dsh sees them
Everything else stays at the profile default (native JSONL log, tool-result-pruner).
Telemetry is disabled (DSH_TELEMETRY_MODE=DISABLED).

Notifications are consumed through a subscription and dropped after the mirror takes them,
so the Python process does not retain the whole conversation (RSS fairness).
"""

from __future__ import annotations

import hashlib
import os
import shutil
import subprocess
import tempfile
import time
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from deepseek_harness import DeepSeekHarness

from bench.common.config import FAKE_API_KEY, FAKE_LLM_URL
from bench.common.procs import FAKE_MCP_URL, OBJECTS_MCP_URL

PROMPT = "Query the wafers one by one with query_wafer until you are told to stop."
MODEL = "deepseek-v4-flash"

PLUGIN_DIR = Path(__file__).resolve().parent / "plugins"
SPILL_TOKENS = 20_000  # DSH-base spill threshold, same as deepagents' eviction (decision 2026-11-26)

PATCH_COMMON = """\
- id: session-log-deepseek
  config:
    enabled: false
"""

# base: dsh's spill seam with a MinIO backend (plugins/spill-minio/index.js) instead of local files,
# and a reference-only policy (plugins/spill-minio/policy.js) instead of dsh-spill-policy, whose
# preview is as large as its threshold. The model reads results back with the `objects` MCP
# server's read_object.
PATCH_SPILL_MINIO = """\
- id: spill-local
  disabled: true
- id: spill-policy
  disabled: true
"""

# offload: results are offloaded before dsh sees them (MCP proxy); spill stays off
PATCH_SPILL_OFF = """\
- id: spill-policy
  config: {{}}
"""

PATCH_INSERT = """\
- insert:
{spill_row}    - id: mcp-fab
      name: '@deepseek-ai/dsh-mcp-client'
      config:
        serverName: fab
        transport: streamable-http
        url: {mcp_url}
        toolCallTimeoutMs: 600000
{objects_row}"""

SPILL_ROW = """\
    - id: spill-minio
      name: 'bench-dsh-spill-minio'
      config:
        prefix: '{prefix}'
    - id: spill-ref-policy
      name: 'bench-dsh-spill-minio/policy.js'
      config:
        thresholdTokens: {spill_tokens}
"""

OBJECTS_ROW = """\
    - id: mcp-objects
      name: '@deepseek-ai/dsh-mcp-client'
      config:
        serverName: objects
        transport: streamable-http
        url: {objects_url}
"""


@dataclass
class DshRun:
    home: Path
    cwd: Path
    session_id: str
    finish_reason: str | None = None
    final_response: str = ""
    event_types: Counter = field(default_factory=Counter)
    max_event_bytes_hint: int = 0
    runtime_pid: int | None = None


def _plugin_digest() -> str:
    h = hashlib.sha256()
    for f in sorted((PLUGIN_DIR / "spill-minio").iterdir()):
        h.update(f.name.encode() + f.read_bytes())
    return h.hexdigest()[:12]


def profile_template() -> Path:
    """A dsh_home whose `sdk` profile has the bench plugins installed (`dsh plugin add`), built once.

    Plugins must be installed into the profile's package tree so their imports of dsh packages
    resolve; new_run copies this profile into each fresh home, like a pre-built image would, so
    install time never counts as run or restore time."""
    tpl = Path(tempfile.gettempdir()) / f"bench-dsh-profile-{_plugin_digest()}"
    if (tpl / "profiles" / "sdk" / "node_modules").exists():
        return tpl
    shutil.rmtree(tpl, ignore_errors=True)
    tpl.mkdir(parents=True)
    from deepseek_harness_runtime import bundled_runtime_path
    exe, env = str(bundled_runtime_path()), {**os.environ, "DSH_HOME": str(tpl)}
    subprocess.run([exe, "--profile", "sdk", "--dump-default-config"], env=env, check=True,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run([exe, "plugin", "--profile", "sdk", "add", f"file:{PLUGIN_DIR / 'spill-minio'}"], env=env,
                   check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return tpl


def new_run(base: Path | None = None, session_id: str = "dsh-001") -> DshRun:
    home = Path(tempfile.mkdtemp(prefix="dshrun_", dir=base)).resolve()
    shutil.copytree(profile_template() / "profiles", home / "profiles", symlinks=True)
    (home / "cwd").mkdir()
    return DshRun(home=home, cwd=home / "cwd", session_id=session_id)


def patch_text(mcp_url: str, spill_prefix: str | None) -> str:
    """spill_prefix set: DSH-base (spill to MinIO under that prefix); None: spill off (DSH-offload)."""
    if spill_prefix is None:
        return PATCH_COMMON + PATCH_SPILL_OFF + PATCH_INSERT.format(spill_row="", mcp_url=mcp_url, objects_row="")
    spill_row = SPILL_ROW.format(prefix=spill_prefix, spill_tokens=SPILL_TOKENS)
    return (PATCH_COMMON + PATCH_SPILL_MINIO
            + PATCH_INSERT.format(spill_row=spill_row, mcp_url=mcp_url,
                                  objects_row=OBJECTS_ROW.format(objects_url=OBJECTS_MCP_URL)))


def build_harness(run: DshRun, mcp_url: str = FAKE_MCP_URL, extra_patches: tuple[str, ...] = (),
                  spill_prefix: str | None = "dsh-spill") -> DeepSeekHarness:
    """Default (spill_prefix set): DSH-base. Pass spill_prefix=None with the proxy URL for DSH-offload."""
    patch = run.home / "bench.patch.yml"
    patch.write_text(patch_text(mcp_url, spill_prefix))
    return DeepSeekHarness(dsh_home=str(run.home), cwd=str(run.cwd), model=MODEL, base_url=FAKE_LLM_URL,
                           api_key=FAKE_API_KEY, patches=(str(patch), *extra_patches),
                           env={"DSH_TELEMETRY_MODE": "DISABLED"}, initialize_timeout_seconds=120)


def _wait_idle(client: Any, sub: Any, run: DshRun, message_id: str,
               on_event: Callable[[str, dict[str, Any]], None] | None) -> None:
    received = False
    last_assistant = ""
    for_types = run.event_types
    while True:
        n = sub.next()
        p = n.payload
        if n.method == "session.event" and p.get("sessionId") == run.session_id:
            ev = p["event"]
            for_types[ev.get("type")] += 1
            if on_event is not None:
                on_event(run.session_id, ev)
            if ev.get("type") == "agent/inbox/spliced":
                ins = (ev.get("data") or {}).get("inserted") or []
                received = received or any(isinstance(m, dict) and m.get("id") == message_id for m in ins)
            elif ev.get("type") == "assistant/message":
                msg = (ev.get("data") or {}).get("message") or {}
                texts = [b.get("text", "") for b in msg.get("content") or [] if b.get("type") == "text"]
                if texts:
                    last_assistant = texts[-1]
            elif ev.get("type") == "turn/end":
                reason = (ev.get("data") or {}).get("reason")
                run.finish_reason = reason.get("kind") if isinstance(reason, dict) else reason
        elif (received and n.method == "session.status" and p.get("sessionId") == run.session_id
              and p.get("status") == "idle"):
            run.final_response = last_assistant
            return


def run_conversation(run: DshRun, prompt: str = PROMPT, *, on_event=None, resume: bool = False,
                     harness: DeepSeekHarness | None = None, **kw: Any) -> DshRun:
    h = harness or build_harness(run, **kw)
    try:
        if resume:
            h.resume_session(run.session_id)
        else:
            h.start()
        client = h.client
        run.runtime_pid = getattr(getattr(client, "_proc", None), "pid", None)
        with client.subscribe_session_notifications(run.session_id) as sub:
            message_id = client.session_prompt(run.session_id, [{"type": "text", "text": prompt}],
                                               notification_subscription=sub)
            _wait_idle(client, sub, run, message_id, on_event)
    finally:
        if harness is None:
            h.close()
    return run


def header_source(run: DshRun):
    """For DshPgMirror(header_source=...): read the header line from this run's native log."""
    from bench.dsh.restore import read_native_header
    return lambda sid: read_native_header(run.home, sid)


def variant_kwargs(variant: str, prefix: str) -> dict[str, Any]:
    """run_conversation/build_harness options for a variant. base: spill to MinIO under `prefix`;
    offload: MCP through the offloading proxy (which uses its own prefix), spill off."""
    from bench.common.procs import PROXY_MCP_URL
    if variant == "offload":
        return {"mcp_url": PROXY_MCP_URL, "spill_prefix": None}
    return {"spill_prefix": prefix}
