"""Claude Agent SDK: restore a session from PostgreSQL on a fresh machine.

Transcript: the SDK's own resume path (`resume=<id>` + `session_store=`) loads it from the
SessionStore (sdk_session_entry) into a temp CLAUDE_CONFIG_DIR. Nothing to do here.

Tool-results cache (SDK-base only): for results above Claude Code's inline ceiling the
conversation holds only a preview and the absolute path of `tool-results/<tool_use_id>.json`.
On a fresh machine that file is gone. `restore_tool_results_cache` rewrites each of them at the
recorded path from the full result in sdk_tool_result, in the CLI's own format
(JSON content blocks, indent 2), so the model's reference works again.
SDK-offload has no such files: the conversation holds MinIO handles.
"""

from __future__ import annotations

import json
import re
import time
from pathlib import Path
from typing import Any

import psycopg

SAVED = re.compile(r"Full output saved to: (\S+)")


def _tool_result_texts(entry: dict[str, Any]):
    content = (entry.get("message") or {}).get("content")
    if not isinstance(content, list):
        return
    for b in content:
        if isinstance(b, dict) and b.get("type") == "tool_result":
            c = b.get("content")
            text = c if isinstance(c, str) else "".join(x.get("text", "") for x in c or [] if isinstance(x, dict))
            yield b.get("tool_use_id"), text


def restore_tool_results_cache(dsn: str, session_id: str, entry_table: str = "sdk_session_entry",
                               result_table: str = "sdk_tool_result") -> dict[str, Any]:
    t0 = time.perf_counter()
    with psycopg.connect(dsn) as c:
        entries = [r[0] for r in c.execute(
            f"SELECT entry FROM {entry_table} WHERE session_id=%s AND entry->>'type'='user' "
            f"AND entry::text LIKE %s ORDER BY id", (session_id, "%Full output saved to:%"))]
        paths = {}
        for e in entries:
            for tid, text in _tool_result_texts(e):
                m = SAVED.search(text)
                if tid and m:
                    paths[tid] = m.group(1)
        rows = c.execute(f"SELECT tool_use_id, content FROM {result_table} WHERE tool_use_id = ANY(%s)",
                         (list(paths),)).fetchall() if paths else []
    written = 0
    for tid, content in rows:
        p = Path(paths[tid])
        p.parent.mkdir(parents=True, exist_ok=True)
        # jsonb sorts object keys; put "type" first again, as the CLI writes its content blocks
        if isinstance(content, list):
            content = [{"type": b["type"], **{k: v for k, v in b.items() if k != "type"}}
                       if isinstance(b, dict) and "type" in b else b for b in content]
        data = json.dumps(content, indent=2, ensure_ascii=False).encode()
        p.write_bytes(data)
        written += len(data)
    missing = sorted(set(paths) - {r[0] for r in rows})
    return {"files": len(rows), "bytes": written, "missing": missing, "total_s": round(time.perf_counter() - t0, 3)}
