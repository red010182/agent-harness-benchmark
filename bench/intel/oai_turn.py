"""OAI (openai-agents 0.26.0) turn for the intelligence benchmark. Runs in envs/openai_agents (openai>=3).

Same contract as bench/intel/turn.py: one user turn per process; the conversation lives in the SDK's own
SQLAlchemySession on MariaDB (intel_oai, session id = run id), so turn 2 resumes from the DB.

    uv run --project envs/openai_agents python -m bench.intel.oai_turn --run-id R --run-dir D --mcp-url U \
        --gateway G --layer A --turn 0 --prompt-file P --out O
"""

from __future__ import annotations

import argparse
import asyncio
import time
import traceback
from pathlib import Path
from typing import Any

import orjson

from bench.intel.prompts import MAX_TURNS, SYSTEM_PROMPT
from bench.oai.agent import db_url

DUMMY_KEY = "sk-gateway-holds-the-real-key"
MODEL = "glm-5.3-flash"


async def run(a: argparse.Namespace, prompt: str) -> dict[str, Any]:
    from agents import Agent, OpenAIChatCompletionsModel, RunConfig, Runner, set_tracing_disabled
    from agents.extensions.memory.sqlalchemy_session import SQLAlchemySession
    from agents.mcp import MCPServerStreamableHttp
    from openai import AsyncOpenAI
    from sqlalchemy.ext.asyncio import create_async_engine

    set_tracing_disabled(True)                     # tracing would upload to OpenAI
    engine = create_async_engine(db_url("intel_oai"))
    try:
        session = SQLAlchemySession(a.run_id, engine=engine)
        client = AsyncOpenAI(base_url=f"{a.gateway}/r/{a.run_id}/openai", api_key=DUMMY_KEY, max_retries=0,
                             timeout=600)
        async with MCPServerStreamableHttp(params={"url": a.mcp_url, "timeout": 60, "sse_read_timeout": 1800},
                                           name="shop", cache_tools_list=True,
                                           client_session_timeout_seconds=600) as shop:
            agent = Agent(name="shop_agent", model=OpenAIChatCompletionsModel(model=MODEL, openai_client=client),
                          mcp_servers=[shop], **({"instructions": SYSTEM_PROMPT} if a.layer == "A" else {}))
            res = await Runner.run(agent, input=prompt, session=session, max_turns=MAX_TURNS,
                                   run_config=RunConfig(tracing_disabled=True))
        return {"final_text": str(res.final_output or ""), "items": len(await session.get_items())}
    finally:
        await engine.dispose()


def main() -> None:
    ap = argparse.ArgumentParser()
    for k in ("--run-id", "--run-dir", "--mcp-url", "--gateway", "--prompt-file", "--out"):
        ap.add_argument(k, required=True)
    ap.add_argument("--layer", choices=["A", "B"], default="A")
    ap.add_argument("--turn", type=int, default=0)
    ap.add_argument("--side", default="oai")
    a = ap.parse_args()
    t0 = time.monotonic()
    res: dict[str, Any] = {"side": "oai", "turn": a.turn, "error": None}
    try:
        res.update(asyncio.run(run(a, Path(a.prompt_file).read_text(encoding="utf-8"))))
    except BaseException as e:  # noqa: BLE001
        res["error"] = f"{type(e).__name__}: {str(e)[:2000]}"
        res["traceback"] = traceback.format_exc()[-6000:]
    res["elapsed_s"] = round(time.monotonic() - t0, 2)
    Path(a.out).write_bytes(orjson.dumps(res, default=str, option=orjson.OPT_INDENT_2))


if __name__ == "__main__":
    main()
