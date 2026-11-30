"""LangChain tools backed by the fab MCP server, using the mcp 2.x client directly.

`langchain-mcp-adapters` (0.3.2) pins mcp<2, so this thin adapter replaces it.
The SSE event size limit (mcp default 1 MiB) is disabled: max_sse_event_size=None.
"""

from __future__ import annotations

from contextlib import AsyncExitStack
from typing import Any

from langchain_core.tools import StructuredTool, ToolException
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
from mcp.types import TextContent


class MCPToolError(ToolException, RuntimeError):
    """A tool returned is_error. ToolException: LangChain's handle_tool_error shows the message to the model
    instead of aborting the agent (found in the 2026-11-28 pilot: a plain RuntimeError killed DA runs).
    RuntimeError: callers that catch RuntimeError keep working."""


class FabMCP:
    """One MCP session for the whole run; exposes the server's tools as LangChain tools."""

    def __init__(self, url: str, max_sse_event_size: int | None = None) -> None:
        self.url = url
        self.max_sse_event_size = max_sse_event_size
        self._stack: AsyncExitStack | None = None
        self.client: Client | None = None

    async def __aenter__(self) -> FabMCP:
        self._stack = AsyncExitStack()
        transport = streamable_http_client(self.url, max_sse_event_size=self.max_sse_event_size)
        self.client = await self._stack.enter_async_context(Client(transport))
        return self

    async def __aexit__(self, *exc: Any) -> None:
        assert self._stack is not None
        await self._stack.aclose()

    async def call(self, name: str, arguments: dict[str, Any]) -> str:
        assert self.client is not None
        result = await self.client.call_tool(name, arguments)
        text = "".join(c.text for c in result.content if isinstance(c, TextContent))
        if result.is_error:
            raise MCPToolError(f"MCP tool {name} failed: {text[:2000]}")
        return text

    async def langchain_tools(self) -> list[StructuredTool]:
        assert self.client is not None
        listed = await self.client.list_tools()
        tools = []
        for t in listed.tools:
            async def _call(_name: str = t.name, **kwargs: Any) -> str:
                return await self.call(_name, kwargs)

            tools.append(StructuredTool(
                name=t.name,
                description=t.description or t.name,
                args_schema=t.input_schema,
                coroutine=_call,
                handle_tool_error=True,
            ))
        return tools
