"""DA-offload: middleware that moves large tool results to MinIO (shared core: bench.common.offload).

Runs inside deepagents' FilesystemMiddleware (user middleware comes after the base stack, so its
wrap_tool_call is closer to the tool): the result is offloaded before eviction can see it, the
ToolMessage carries only the ~2 KB handle, and the `files` channel stays empty.
Also contributes a `read_object(handle, offset, limit)` tool so the model can read results back.
"""

from __future__ import annotations

import asyncio
from typing import Any

from langchain.agents.middleware import AgentMiddleware
from langchain_core.messages import ToolMessage
from langchain_core.tools import StructuredTool

from bench.common.offload import READ_LIMIT_DEFAULT, Offloader


def _text(content: Any) -> str | None:
    if isinstance(content, str):
        return content
    if isinstance(content, list) and all(isinstance(b, dict) and b.get("type") == "text" for b in content):
        return "".join(b["text"] for b in content)
    return None


class OffloadMiddleware(AgentMiddleware):
    def __init__(self, offloader: Offloader) -> None:
        super().__init__()
        self.offloader = offloader

        async def read_object(handle: str, offset: int = 0, limit: int = READ_LIMIT_DEFAULT) -> str:
            """Read characters [offset, offset+limit) of an offloaded tool result."""
            return await asyncio.to_thread(offloader.read_object, handle, offset, limit)

        self.tools = [StructuredTool.from_function(coroutine=read_object, name="read_object")]

    async def awrap_tool_call(self, request, handler):  # type: ignore[override]
        out = await handler(request)
        if isinstance(out, ToolMessage) and request.tool_call["name"] != "read_object":
            text = _text(out.content)
            if text is not None and len(text) > self.offloader.threshold_chars:
                handle = await asyncio.to_thread(self.offloader.maybe_offload, text)
                return out.model_copy(update={"content": handle})
        return out
