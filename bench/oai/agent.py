"""OpenAI Agents SDK side (openai-agents 0.26.0, decision 2026-11-28).

Runs in its own venv (envs/openai_agents): openai-agents needs openai>=3, ADK's litellm needs openai<3.
exp_fair starts it as a subprocess: `uv run --project envs/openai_agents python -m bench.oai.agent …`.

Model: OpenAIChatCompletionsModel -> the fake LLM's /v1/chat/completions. Tools: MCPServerStreamableHttp
(the offloading proxy in the fair runs). Persistence: the SDK's own SQLAlchemySession on MariaDB
(mysql+aiomysql), write accounting by bench.mariadb.sa_accounting. Tracing is disabled (no upload).

Output: a JSON stats file {appends, final_output, items, error}.
"""

from __future__ import annotations

import argparse
import asyncio
import time
from pathlib import Path
from typing import Any

import orjson

from bench.common.config import FAKE_LLM_URL, FAKE_MODEL
from bench.mariadb import conn
from bench.mariadb.sa_accounting import TxnAccounting

PROMPT = "Query the wafers one by one with query_wafer until you are told to stop."
OAI_TABLES = ["agent_messages", "agent_sessions"]
MAX_TURNS = 1_000_000

# SQLAlchemySession(create_tables=True) fails on MySQL/MariaDB: its `String` columns have no length
# ("VARCHAR requires a length on dialect mysql"). We create the same schema ourselves, adding only the
# VARCHAR length. message_data keeps the declared `Text` (MySQL TEXT, 64 KB max) unless
# message_type="LONGTEXT" (the one-line fix, used to see the no-offload runs past that limit).
DDL = [
    """CREATE TABLE IF NOT EXISTS agent_sessions (
        session_id VARCHAR(255) NOT NULL PRIMARY KEY,
        created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP) ENGINE=InnoDB""",
    """CREATE TABLE IF NOT EXISTS agent_messages (
        id INTEGER NOT NULL AUTO_INCREMENT PRIMARY KEY,
        session_id VARCHAR(255) NOT NULL,
        message_data {message_type} NOT NULL,
        created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        INDEX idx_agent_messages_session_id (session_id, id),
        FOREIGN KEY (session_id) REFERENCES agent_sessions (session_id) ON DELETE CASCADE) ENGINE=InnoDB""",
]


def create_tables(database: str, message_type: str = "TEXT") -> None:
    c = conn.connect(database)
    try:
        with c.cursor() as cur:
            for d in DDL:
                cur.execute(d.format(message_type=message_type))
    finally:
        c.close()


def db_url(database: str) -> str:
    return f"mysql+aiomysql://{conn.USER}:{conn.PASSWORD}@{conn.HOST}:{conn.PORT}/{database}"


async def run_conversation(sid: str, database: str, mcp_url: str, prompt: str, resume: bool,
                           stats_path: Path | None, message_type: str = "TEXT") -> dict[str, Any]:
    from agents import Agent, OpenAIChatCompletionsModel, RunConfig, Runner, set_tracing_disabled
    from agents.extensions.memory.sqlalchemy_session import SQLAlchemySession
    from agents.mcp import MCPServerStreamableHttp
    from openai import AsyncOpenAI
    from sqlalchemy.ext.asyncio import create_async_engine

    set_tracing_disabled(True)
    create_tables(database, message_type)
    engine = create_async_engine(db_url(database))
    acct = TxnAccounting(engine.sync_engine)
    out: dict[str, Any] = {"appends": [], "final_output": None, "items": None, "error": None}

    def dump() -> None:
        out["appends"] = [a.to_dict() for a in acct.appends]
        if stats_path:
            stats_path.write_bytes(orjson.dumps(out))

    try:
        session = SQLAlchemySession(sid, engine=engine)
        if not resume:
            await session.clear_session()
        client = AsyncOpenAI(base_url=f"{FAKE_LLM_URL}/v1", api_key="sk-fake-benchmark-key",
                             default_headers={"x-bench-side": "oai"}, max_retries=0, timeout=600)
        async with MCPServerStreamableHttp(params={"url": mcp_url, "timeout": 60, "sse_read_timeout": 1800},
                                           name="fab", cache_tools_list=True, client_session_timeout_seconds=1800) as fab:
            agent = Agent(name="fab_agent", model=OpenAIChatCompletionsModel(model=FAKE_MODEL, openai_client=client),
                          mcp_servers=[fab])
            res = await Runner.run(agent, input=prompt, session=session, max_turns=MAX_TURNS,
                                   run_config=RunConfig(tracing_disabled=True))
        out["final_output"] = str(res.final_output)
        out["items"] = len(await session.get_items())
    except Exception as e:
        out["error"] = f"{type(e).__name__}: {str(e)[:400]}"
    finally:
        dump()
        await engine.dispose()
    return out


async def load_items(sid: str, database: str) -> int:
    """Restore check: read the session back from the DB in a fresh process."""
    from agents.extensions.memory.sqlalchemy_session import SQLAlchemySession
    from sqlalchemy.ext.asyncio import create_async_engine
    engine = create_async_engine(db_url(database))
    try:
        return len(await SQLAlchemySession(sid, engine=engine).get_items())
    finally:
        await engine.dispose()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["run", "load"])
    ap.add_argument("--sid", required=True)
    ap.add_argument("--database", required=True)
    ap.add_argument("--mcp-url", default="")
    ap.add_argument("--prompt", default=PROMPT)
    ap.add_argument("--resume", action="store_true")
    ap.add_argument("--stats", default="")
    ap.add_argument("--message-type", default="TEXT", choices=["TEXT", "LONGTEXT"])
    a = ap.parse_args()
    if a.cmd == "load":
        import agents.extensions.memory.sqlalchemy_session  # noqa: F401  # imports are not part of the DB read
        import sqlalchemy.ext.asyncio  # noqa: F401
        t0 = time.perf_counter()
        n = asyncio.run(load_items(a.sid, a.database))
        Path(a.stats).write_bytes(orjson.dumps({"items": n, "load_s": time.perf_counter() - t0}))
        return
    r = asyncio.run(run_conversation(a.sid, a.database, a.mcp_url, a.prompt, a.resume,
                                     Path(a.stats) if a.stats else None, a.message_type))
    if r["error"]:
        raise SystemExit(f"error: {r['error']}")


if __name__ == "__main__":
    main()
