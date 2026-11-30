"""Claude Agent SDK side: build options and run one scripted conversation.

The SDK spawns its bundled Claude Code CLI; every run gets a fresh CLAUDE_CONFIG_DIR and cwd,
and setting_sources=[] so nothing from the user's ~/.claude (hooks, plugins) leaks in.
"""

from __future__ import annotations

import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import claude_agent_sdk
from claude_agent_sdk import ClaudeAgentOptions, query

from bench.common.config import FAKE_API_KEY, FAKE_LLM_URL, FAKE_MODEL
from bench.common.procs import FAKE_MCP_URL

BUNDLED_CLI = Path(claude_agent_sdk.__file__).parent / "_bundled" / "claude"
PROMPT = "Query the wafers one by one with query_wafer until you are told to stop."


@dataclass
class SDKRun:
    config_dir: Path
    cwd: Path
    session_id: str | None = None
    result: Any = None
    messages: list[Any] = field(default_factory=list)
    stderr: list[str] = field(default_factory=list)


def build_options(run: SDKRun, mcp_url: str = FAKE_MCP_URL, **overrides: Any) -> ClaudeAgentOptions:
    env = {
        "ANTHROPIC_BASE_URL": FAKE_LLM_URL,
        "ANTHROPIC_API_KEY": FAKE_API_KEY,
        "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
        "CLAUDE_CONFIG_DIR": str(run.config_dir),
        "ANTHROPIC_CUSTOM_HEADERS": "x-bench-side: sdk",
        "ENABLE_TOOL_SEARCH": "false",
        # SDK option A (2026-11-26): keep MCP results inline as far as Claude Code allows. This lifts the
        # MCP token gate; the per-tool inline ceiling comes from the fake MCP's _meta (CLI cap 500k chars).
        "MAX_MCP_OUTPUT_TOKENS": "1000000",
    }
    env.update(overrides.pop("env", {}))
    kw: dict[str, Any] = dict(
        model=FAKE_MODEL,
        cwd=str(run.cwd),
        cli_path=str(BUNDLED_CLI),
        setting_sources=[],
        env=env,
        mcp_servers={"fab": {"type": "http", "url": mcp_url}},
        allowed_tools=["mcp__fab__query_wafer", "mcp__fab__get_status", "mcp__fab__read_object"],
        stderr=run.stderr.append,
    )
    kw.update(overrides)
    return ClaudeAgentOptions(**kw)


def new_run(base: Path | None = None) -> SDKRun:
    root = Path(tempfile.mkdtemp(prefix="sdkrun_", dir=base))
    (root / "config").mkdir()
    (root / "cwd").mkdir()
    return SDKRun(config_dir=root / "config", cwd=root / "cwd")


async def run_conversation(run: SDKRun, prompt: str = PROMPT, **overrides: Any) -> SDKRun:
    opts = build_options(run, **overrides)
    async for m in query(prompt=prompt, options=opts):
        run.messages.append(m)
        if type(m).__name__ == "SystemMessage" and m.subtype == "init":
            run.session_id = m.data.get("session_id")
        if type(m).__name__ == "ResultMessage":
            run.result = m
    return run
