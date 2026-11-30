"""DeepSeek Harness: restore a session from PostgreSQL on a fresh machine.

The runtime resumes only from its native log (`<dsh_home>/sessions/<project>/<id>/session.v4.jsonl[.zstd]`).
PG holds the header (dsh_session_header) and every event (dsh_session_event, seq 0..n), so the log can
be rebuilt exactly: header line + one event per line, Zstandard-compressed with frame checksums
(`session.v4.jsonl.zstd`, the profile's default `compression: 'zstd'`; the backend refuses a raw
`.jsonl` under that setting). The header must be alone in the first frame, events follow in one
more frame (the backend writes one frame per appended batch).

The header's `cwd` is rewritten to the new workspace (the original path does not exist on the new
machine); everything else is byte-for-byte what PG holds.
"""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

import orjson
import zstandard

from bench.dsh.pg_mirror import DshPgMirror


def project_dir_name(cwd: str) -> str:
    """dsh's readable project directory for a cwd: '/a/b' -> '--a-b--' (observed layout)."""
    return "-" + cwd.replace("/", "-") + "--"


def read_native_header(home: Path, session_id: str) -> dict[str, Any] | None:
    """First line of the runtime's own log (used by the mirror to store the header in PG)."""
    for f in home.glob(f"sessions/*/{session_id}/session.v*.jsonl*"):
        try:
            if f.suffix == ".zstd":
                with zstandard.ZstdDecompressor().stream_reader(f.open("rb")) as r:
                    head = b""
                    while b"\n" not in head:
                        chunk = r.read(4096)
                        if not chunk:
                            break
                        head += chunk
            else:
                head = f.open("rb").readline()
            line = head.split(b"\n", 1)[0]
            return orjson.loads(line) if line else None
        except (OSError, zstandard.ZstdError, orjson.JSONDecodeError):
            return None
    return None


def restore_session(dsn: str | None, session_id: str, home: Path, cwd: Path, mirror: Any = None) -> dict[str, Any]:
    """Rebuild the native log of `session_id` from the DB under a fresh dsh_home. Returns timing/size.
    `mirror`: any object with load_header()/load() (default: the PostgreSQL mirror for `dsn`)."""
    t0 = time.perf_counter()
    m = mirror if mirror is not None else DshPgMirror(dsn)
    header = m.load_header(session_id)
    events = m.load(session_id)
    t_read = time.perf_counter() - t0
    if header is None or not events:
        raise LookupError(f"session {session_id!r} not in PG (header={header is not None}, events={len(events)})")
    if [e["seq"] for e in events] != list(range(len(events))):
        raise ValueError("event seq is not contiguous from 0")
    header = {**header, "cwd": str(cwd)}
    d = home / "sessions" / project_dir_name(str(cwd)) / session_id
    d.mkdir(parents=True, exist_ok=True)
    head = orjson.dumps(header) + b"\n"
    rows = b"".join(orjson.dumps(e) + b"\n" for e in events)
    body = head + rows
    # the backend's layout: the header line alone in the first frame, then appended batches
    z = zstandard.ZstdCompressor(write_checksum=True)
    packed = z.compress(head) + z.compress(rows)
    (d / f"session.v{header['version']}.jsonl.zstd").write_bytes(packed)
    return {"events": len(events), "bytes": len(body), "file_bytes": len(packed), "read_s": round(t_read, 3),
            "total_s": round(time.perf_counter() - t0, 3)}
