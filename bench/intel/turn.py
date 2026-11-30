"""Run ONE user turn of one task with one harness, in a fresh process (decision 2026-11-28).

Every turn is its own process, so a second turn always resumes from the harness's database (the
memory tasks' restart comes for free and is the same for all five). Each harness persists to its own
MariaDB database (intel_<side>); its session id is the run id (SDK: the CLI's id, kept in the run dir).

LLM: the gateway (bench/intel/gateway.py), Anthropic wire for DA/SDK/DSH, OpenAI wire for ADK/OAI.
Built-in tools (decision 2026-11-28): shell, host file system and web off; planning tools (todo,
subagents) on. DA's file tools stay: they work on a virtual file system in the graph state, not the host.

    python -m bench.intel.turn --side da --run-id R --mcp-url U --gateway G --layer A --prompt-file P --out O
OAI runs in its own venv: python -m bench.intel.oai_turn (same arguments).
"""

from __future__ import annotations

import argparse
import asyncio
import os
import shutil
import time
import traceback
from pathlib import Path
from typing import Any

import orjson

from bench.intel.prompts import MAX_TURNS, SYSTEM_PROMPT
from bench.mariadb import conn

DUMMY_KEY = "sk-gateway-holds-the-real-key"
MODEL = "glm-5.3-flash"
MAX_TOKENS = 16384


def anthropic_url(gw: str, run: str) -> str:
    return f"{gw}/r/{run}/anthropic"


def openai_url(gw: str, run: str) -> str:
    return f"{gw}/r/{run}/openai"


# ------------------------------------------------------------------ DA (deepagents)

# deepagents' built-in file tools write to a virtual filesystem kept in graph state (StateBackend), not to disk.
# On analysis tasks DA saved its report there ("Updated file /work/out/...") and the sandbox never saw it. The
# other harnesses have no file tools (SDK's Read/Write/Edit are disabled), so hide them here too; `task` stays,
# matching SDK's Task. FilesystemMiddleware itself cannot be removed, so use the profile's excluded_tools, which
# also applies to the general-purpose subagent.
DA_EXCLUDED_TOOLS = frozenset({"ls", "read_file", "write_file", "edit_file", "delete", "glob", "grep", "execute"})


def register_da_profile() -> None:
    from deepagents import HarnessProfile, register_harness_profile
    register_harness_profile(f"anthropic:{MODEL}", HarnessProfile(excluded_tools=DA_EXCLUDED_TOOLS))


async def turn_da(a: argparse.Namespace, prompt: str) -> dict[str, Any]:
    from deepagents import create_deep_agent
    from langchain_anthropic import ChatAnthropic

    from bench.da.mcp_tools import FabMCP
    from bench.mariadb.da_saver import MariaDBSaver
    register_da_profile()
    model = ChatAnthropic(model=MODEL, base_url=anthropic_url(a.gateway, a.run_id), api_key=DUMMY_KEY,
                          max_retries=0, timeout=600, max_tokens=MAX_TOKENS)
    async with MariaDBSaver("intel_da") as saver, FabMCP(a.mcp_url) as mcp:
        tools = await mcp.langchain_tools()
        kw = {"system_prompt": SYSTEM_PROMPT} if a.layer == "A" else {}
        agent = create_deep_agent(model=model, tools=tools, checkpointer=saver, **kw)
        out = await agent.ainvoke({"messages": [{"role": "user", "content": prompt}]},
                                  config={"configurable": {"thread_id": a.run_id}, "recursion_limit": 2 * MAX_TURNS + 10})
        await saver.aflush()
    last = out["messages"][-1]
    text = last.content if isinstance(last.content, str) else "".join(
        b.get("text", "") for b in last.content if isinstance(b, dict) and b.get("type") == "text")
    return {"final_text": text}


# ------------------------------------------------------------------ SDK (Claude Agent SDK)

SDK_TOOLS = ["TodoWrite", "Task"]           # planning built-ins only; no Bash, Read, Write, Edit, Web*


async def turn_sdk(a: argparse.Namespace, prompt: str) -> dict[str, Any]:
    from claude_agent_sdk import ClaudeAgentOptions, query

    from bench.mariadb.sdk_store import MariaDBStepStore, step_options
    from bench.sdk.agent import BUNDLED_CLI
    run_dir = Path(a.run_dir)
    # Fresh CLAUDE_CONFIG_DIR every turn (the CLI's local transcript lives there), so the conversation can only
    # come back from the DB. The cwd PATH stays the same: the session store is keyed by project (from the cwd).
    home = run_dir / f"sdk_home_turn{a.turn}"
    (home / "config").mkdir(parents=True, exist_ok=True)
    cwd = run_dir / "sdk_cwd"
    if cwd.exists():
        shutil.rmtree(cwd)
    cwd.mkdir()
    sid_file = run_dir / "sdk_session_id"
    store = MariaDBStepStore("intel_sdk")
    await store.setup()
    env = {"ANTHROPIC_BASE_URL": anthropic_url(a.gateway, a.run_id), "ANTHROPIC_API_KEY": DUMMY_KEY,
           "ANTHROPIC_MODEL": MODEL, "ANTHROPIC_SMALL_FAST_MODEL": MODEL, "ANTHROPIC_DEFAULT_HAIKU_MODEL": MODEL,
           "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1", "CLAUDE_CONFIG_DIR": str(home / "config"),
           "DISABLE_TELEMETRY": "1", "DISABLE_ERROR_REPORTING": "1", "ENABLE_TOOL_SEARCH": "false"}
    system: Any = SYSTEM_PROMPT if a.layer == "A" else {"type": "preset", "preset": "claude_code"}
    extra: dict[str, Any] = {}
    if a.turn > 0:
        extra["resume"] = sid_file.read_text().strip()
    stderr: list[str] = []
    opts = ClaudeAgentOptions(model=MODEL, cwd=str(cwd), cli_path=str(BUNDLED_CLI), setting_sources=[],
                              env=env, system_prompt=system, tools=SDK_TOOLS,
                              mcp_servers={"shop": {"type": "http", "url": a.mcp_url}},
                              allowed_tools=["mcp__shop", *SDK_TOOLS], max_turns=MAX_TURNS,
                              stderr=stderr.append, **step_options(store), **extra)
    result, init_tools, session_id = None, None, None
    try:
        async for m in query(prompt=prompt, options=opts):
            name = type(m).__name__
            if name == "SystemMessage" and m.subtype == "init":
                session_id = m.data.get("session_id")
                init_tools = m.data.get("tools")
                if a.turn == 0 and session_id:
                    sid_file.write_text(session_id)
            elif name == "ResultMessage":
                result = m
        await store.commit()
    finally:
        await store.close()
        (run_dir / f"sdk_stderr_turn{a.turn}.log").write_text("\n".join(stderr))
    return {"final_text": getattr(result, "result", None) or "", "session_id": session_id,
            "builtin_tools": init_tools, "sdk_subtype": getattr(result, "subtype", None),
            "sdk_num_turns": getattr(result, "num_turns", None)}


# ------------------------------------------------------------------ DSH (DeepSeek Harness)

DSH_OFF = ["tool-bash", "tool-pwsh", "tool-jobs", "tool-fs", "tool-fs-search", "tool-web", "tool-workflow",
           "tool-skill", "tool-plugin-manager", "tool-working-directory", "user-questions", "jobs"]


def dsh_patch(mcp_url: str, layer: str) -> str:
    lines = ["- id: session-log-deepseek", "  config:", "    enabled: false",
             "- id: spill-policy", "  config: {}"]          # results are offloaded by the shop server
    for pid in DSH_OFF:
        lines += [f"- id: {pid}", "  disabled: true"]
    if layer == "A":
        lines += ["- id: system-prompt", "  config:", f"    personaPrefix: {orjson.dumps(SYSTEM_PROMPT).decode()}"]
    lines += ["- insert:", "    - id: mcp-shop", "      name: '@deepseek-ai/dsh-mcp-client'", "      config:",
              "        serverName: shop", "        transport: streamable-http", f"        url: {mcp_url}",
              "        toolCallTimeoutMs: 600000"]
    return "\n".join(lines) + "\n"


def turn_dsh(a: argparse.Namespace, prompt: str) -> dict[str, Any]:
    from deepseek_harness import DeepSeekHarness

    from bench.dsh.agent import MODEL as DSH_MODEL
    from bench.dsh.agent import header_source, new_run, run_conversation
    from bench.mariadb.dsh_mirror import DshMariaMirror
    conn.use_database("intel_dsh")
    run_dir = Path(a.run_dir)
    run = new_run(run_dir, session_id=a.run_id)           # fresh home every turn: state only from the DB
    restore = None
    if a.turn > 0:
        from bench.dsh.restore import restore_session
        restore = restore_session(None, a.run_id, run.home, run.cwd, mirror=DshMariaMirror("intel_dsh"))
    patch = run.home / "bench.patch.yml"
    patch.write_text(dsh_patch(a.mcp_url, a.layer))
    h = DeepSeekHarness(dsh_home=str(run.home), cwd=str(run.cwd), model=DSH_MODEL,
                        base_url=anthropic_url(a.gateway, a.run_id), api_key=DUMMY_KEY, patches=(str(patch),),
                        env={"DSH_TELEMETRY_MODE": "DISABLED"}, initialize_timeout_seconds=120)
    m = DshMariaMirror("intel_dsh", header_source=header_source(run))
    m.setup()
    try:
        run_conversation(run, prompt, on_event=m.on_event, resume=a.turn > 0, harness=h)
    finally:
        h.close()
        m.close()
    return {"final_text": run.final_response, "finish_reason": run.finish_reason,
            "mirror_errors": m.errors, "restored": bool(restore)}


# ------------------------------------------------------------------ ADK (Google ADK)

async def turn_adk(a: argparse.Namespace, prompt: str) -> dict[str, Any]:
    os.environ.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")
    from google.adk.agents import LlmAgent
    from google.adk.agents.run_config import RunConfig
    from google.adk.apps import App
    from google.adk.models.lite_llm import LiteLlm
    from google.adk.runners import Runner
    from google.adk.tools.mcp_tool import McpToolset, StreamableHTTPConnectionParams
    from google.genai import types

    from bench.mariadb.adk_store import AdkMariaStore
    app_name, user = "intel_adk", "staff"
    model = LiteLlm(model=f"openai/{MODEL}", api_base=openai_url(a.gateway, a.run_id), api_key=DUMMY_KEY,
                    num_retries=0, timeout=600)
    toolset = McpToolset(connection_params=StreamableHTTPConnectionParams(url=a.mcp_url, timeout=60,
                                                                          sse_read_timeout=1800))
    agent = LlmAgent(name="shop_agent", model=model, tools=[toolset],
                     **({"instruction": SYSTEM_PROMPT} if a.layer == "A" else {}))
    store = AdkMariaStore("intel_adk")
    try:
        svc = store.service
        if await svc.get_session(app_name=app_name, user_id=user, session_id=a.run_id) is None:
            await svc.create_session(app_name=app_name, user_id=user, session_id=a.run_id)
        runner = Runner(app=App(name=app_name, root_agent=agent), session_service=svc)
        final = None
        async for ev in runner.run_async(user_id=user, session_id=a.run_id,
                                         new_message=types.Content(role="user", parts=[types.Part(text=prompt)]),
                                         run_config=RunConfig(max_llm_calls=MAX_TURNS)):
            if ev.content and ev.content.parts and any(p.text for p in ev.content.parts):
                final = "".join(p.text or "" for p in ev.content.parts)
    finally:
        await toolset.close()
        await store.close()
    return {"final_text": final or ""}


# ------------------------------------------------------------------ main

def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--side", required=True, choices=["da", "sdk", "dsh", "adk"])
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--run-dir", required=True)
    ap.add_argument("--mcp-url", required=True)
    ap.add_argument("--gateway", required=True)
    ap.add_argument("--layer", choices=["A", "B"], default="A")
    ap.add_argument("--turn", type=int, default=0)
    ap.add_argument("--prompt-file", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    prompt = Path(a.prompt_file).read_text(encoding="utf-8")
    t0 = time.monotonic()
    res: dict[str, Any] = {"side": a.side, "turn": a.turn, "error": None}
    try:
        if a.side == "dsh":
            res.update(turn_dsh(a, prompt))
        else:
            res.update(asyncio.run({"da": turn_da, "sdk": turn_sdk, "adk": turn_adk}[a.side](a, prompt)))
    except BaseException as e:  # noqa: BLE001 — recorded, the runner decides
        res["error"] = f"{type(e).__name__}: {str(e)[:2000]}"
        res["traceback"] = traceback.format_exc()[-6000:]
    res["elapsed_s"] = round(time.monotonic() - t0, 2)
    Path(a.out).write_bytes(orjson.dumps(res, default=str, option=orjson.OPT_INDENT_2))


if __name__ == "__main__":
    main()
