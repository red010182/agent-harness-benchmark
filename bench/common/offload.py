"""Shared offload core for the *-offload variants (decision 2026-11-26).

A tool result whose estimated size exceeds 4,000 tokens (the fake LLM's estimate: chars / 4, so
more than 16,000 characters) is written to MinIO in full; the model gets a ~2 KB handle instead:

    {"offloaded": true, "handle": "s3://bench-offload/<key>", "bytes": ..., "chars": ..., "sha256": ...,
     "preview": <first PREVIEW_CHARS chars>, "read_with": "read_object(handle, offset, limit)"}

`read_object` returns a slice of an offloaded result, so the model can read the full content back.
The same code runs inside the DA middleware and inside the MCP proxy used by SDK and DSH.
"""

from __future__ import annotations

import hashlib
import io
import os
import threading
import time
from dataclasses import dataclass, field

import orjson
from minio import Minio

MINIO_ENDPOINT = os.environ.get("BENCH_MINIO", "127.0.0.1:59000")
MINIO_ACCESS, MINIO_SECRET = "bench", "bench-secret"
BUCKET = "bench-offload"
THRESHOLD_TOKENS = 4_000
THRESHOLD_CHARS = THRESHOLD_TOKENS * 4  # same estimate as the fake LLM (chars / 4)
PREVIEW_CHARS = 1_500
READ_LIMIT_DEFAULT = 16_000


def client() -> Minio:
    return Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS, secret_key=MINIO_SECRET, secure=False)


def ensure_bucket(m: Minio | None = None) -> None:
    m = m or client()
    if not m.bucket_exists(BUCKET):
        m.make_bucket(BUCKET)


def clear_prefix(prefix: str) -> None:
    """Remove a run's objects (each side clears only its own prefix)."""
    m = client()
    ensure_bucket(m)
    for o in list(m.list_objects(BUCKET, prefix=prefix, recursive=True)):
        m.remove_object(BUCKET, o.object_name)


def prefix_stats(prefix: str) -> dict[str, int]:
    m = client()
    objs = list(m.list_objects(BUCKET, prefix=prefix, recursive=True))
    return {"objects": len(objs), "bytes": sum(o.size or 0 for o in objs),
            "max_object_bytes": max((o.size or 0 for o in objs), default=0)}


@dataclass
class PutStat:
    key: str
    bytes: int
    ms: float


@dataclass
class Offloader:
    prefix: str
    threshold_chars: int = THRESHOLD_CHARS
    puts: list[PutStat] = field(default_factory=list)
    _m: Minio = field(default_factory=client, repr=False)
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    _n: int = 0

    def __post_init__(self) -> None:
        ensure_bucket(self._m)

    def maybe_offload(self, text: str) -> str:
        """Return `text` unchanged when small, else store it and return the handle text."""
        if len(text) <= self.threshold_chars:
            return text
        data = text.encode()
        sha = hashlib.sha256(data).hexdigest()
        with self._lock:
            self._n += 1
            key = f"{self.prefix}/{self._n:06d}-{sha[:16]}.json"
        t0 = time.perf_counter()
        self._m.put_object(BUCKET, key, io.BytesIO(data), len(data), content_type="application/json")
        self.puts.append(PutStat(key, len(data), (time.perf_counter() - t0) * 1000))
        return orjson.dumps({
            "offloaded": True, "handle": f"s3://{BUCKET}/{key}", "bytes": len(data), "chars": len(text),
            "sha256": sha, "preview": text[:PREVIEW_CHARS],
            "read_with": "read_object(handle, offset, limit) returns chars [offset, offset+limit)",
        }).decode()

    def read_object(self, handle: str, offset: int = 0, limit: int = READ_LIMIT_DEFAULT) -> str:
        return read_object(handle, offset, limit, self._m)


def read_object(handle: str, offset: int = 0, limit: int = READ_LIMIT_DEFAULT, m: Minio | None = None) -> str:
    """Slice [offset, offset+limit) of an offloaded result, as characters."""
    m = m or client()
    bucket, _, key = handle.removeprefix("s3://").partition("/")
    r = m.get_object(bucket, key)
    try:
        text = r.read().decode()
    finally:
        r.close()
        r.release_conn()
    return text[offset:offset + limit]
