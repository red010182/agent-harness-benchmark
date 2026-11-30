"""Google ADK side (google-adk 2.15.1, decision 2026-11-28).

Model: LiteLlm("openai/<FAKE_MODEL>") -> the fake LLM's /v1/chat/completions (OpenAI wire, as a
vLLM-served open model would be). Tools: McpToolset over Streamable HTTP (the offloading proxy in the
fair runs, the fab server directly in the no-offload runs). Persistence: ADK's DatabaseSessionService
on MariaDB (bench.mariadb.adk_store). The App is resumable (ResumabilityConfig), so an invocation cut
off midway can be resumed by its invocation_id.
"""

from __future__ import annotations

import os

os.environ.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")  # no model-price download from GitHub

from typing import Any

from bench.common.config import FAKE_LLM_URL, FAKE_MODEL
from bench.common.procs import FAKE_MCP_URL

PROMPT = "Query the wafers one by one with query_wafer until you are told to stop."
APP, USER = "bench_adk", "bench-user"
MAX_LLM_CALLS = 1_000_000


def build_app(mcp_url: str = FAKE_MCP_URL):
    from google.adk.agents import LlmAgent
    from google.adk.apps import App, ResumabilityConfig
    from google.adk.models.lite_llm import LiteLlm
    from google.adk.tools.mcp_tool import McpToolset, StreamableHTTPConnectionParams
    model = LiteLlm(model=f"openai/{FAKE_MODEL}", api_base=f"{FAKE_LLM_URL}/v1", api_key="sk-fake-benchmark-key",
                    extra_headers={"x-bench-side": "adk"}, num_retries=0, timeout=600)
    toolset = McpToolset(connection_params=StreamableHTTPConnectionParams(url=mcp_url, timeout=60,
                                                                          sse_read_timeout=1800))
    agent = LlmAgent(name="fab_agent", model=model, tools=[toolset])
    app = App(name=APP, root_agent=agent, resumability_config=ResumabilityConfig(is_resumable=True))
    return app, toolset


def last_invocation_id(session: Any) -> str | None:
    return session.events[-1].invocation_id if session and session.events else None


async def run_conversation(session_id: str, service: Any, *, mcp_url: str = FAKE_MCP_URL, prompt: str | None = PROMPT,
                           resume_invocation: bool = False) -> dict[str, Any]:
    """New message on the session (created if missing), or, with resume_invocation=True, resume the
    session's last invocation from its last persisted event (ADK resumability; no new message)."""
    from google.adk.agents.run_config import RunConfig
    from google.adk.runners import Runner
    from google.genai import types
    app, toolset = build_app(mcp_url)
    try:
        runner = Runner(app=app, session_service=service)
        session = await service.get_session(app_name=APP, user_id=USER, session_id=session_id)
        if session is None:
            session = await service.create_session(app_name=APP, user_id=USER, session_id=session_id)
        kw: dict[str, Any] = {}
        if resume_invocation:
            kw["invocation_id"] = last_invocation_id(session)
        else:
            kw["new_message"] = types.Content(role="user", parts=[types.Part(text=prompt or PROMPT)])
        n_events, final = 0, None
        async for ev in runner.run_async(user_id=USER, session_id=session_id,
                                         run_config=RunConfig(max_llm_calls=MAX_LLM_CALLS), **kw):
            n_events += 1
            if ev.content and ev.content.parts and any(p.text for p in ev.content.parts):
                final = "".join(p.text or "" for p in ev.content.parts)
        return {"events": n_events, "final_text": final, "invocation_id": kw.get("invocation_id")}
    finally:
        await toolset.close()
