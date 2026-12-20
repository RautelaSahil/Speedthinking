"""Event, RequestRecord, and failure signature models."""

from __future__ import annotations

import hashlib
import marshal
import os
import traceback
from typing import Any, Literal

import orjson
from pydantic import BaseModel, Field

Phase = Literal["pre", "incident", "post"]
EventKind = Literal[
    "request",
    "response",
    "db",
    "cache",
    "http_out",
    "clock",
    "rand",
    "auth",
    "exception",
]

BOUNDARY_KINDS = frozenset({"db", "cache", "http_out", "clock", "rand", "auth"})
_SDK_DIR = os.path.dirname(os.path.abspath(__file__))


class Event(BaseModel):
    """Single recorded inbound, outbound, boundary, or exception event."""

    seq: int
    req: str
    ord: int
    phase: Phase = "incident"
    kind: EventKind
    op: str
    args: dict[str, Any] = Field(default_factory=dict)
    result: dict[str, Any] | None = None
    error: dict[str, Any] | None = None
    t_ns: int
    dur_us: int = 0
    fp: str
    incomplete: bool = False


class FailureInfo(BaseModel):
    """Failure metadata and line-number-independent signature for an incident."""

    signature: str
    exc_type: str
    msg_sanitized: str | None = None
    frames: list[dict[str, Any]] = Field(default_factory=list)
    req: str
    status_code: int = 500


class RequestRecord(BaseModel):
    """All events captured for a single inbound HTTP request."""

    req: str
    phase: Phase = "incident"
    started_ns: int
    ended_ns: int
    started_mono: float | None = Field(default=None, exclude=True)
    response_class: str | None = Field(default=None, exclude=True)
    events: list[Event] = Field(default_factory=list)
    had_auth: bool = False
    status_code: int | None = None
    exc_type: str | None = None
    cancelled: bool = False
    incomplete: bool = False
    degraded: bool = False
    dropped_events: int = 0
    truncated_events: int = 0
    redactions: dict[str, int] = Field(default_factory=dict)
    essential_redaction: list[str] = Field(default_factory=list)
    approx_bytes: int = 0
    associated_failures: list[FailureInfo] = Field(default_factory=list)


def response_class(content_type: str, length: int) -> str:
    if length == 0:
        return "empty"
    media = content_type.partition(";")[0].strip().lower()
    return "json" if media == "application/json" or media.endswith("+json") else "text"


def canonical_json(obj: Any) -> bytes:
    """Serialize obj deterministically with sorted keys for fingerprinting."""
    return orjson.dumps(obj, option=orjson.OPT_SORT_KEYS)


def compute_fp(kind: str, op: str, args: dict[str, Any]) -> str:
    """Return the 16-hex SHA-256 fingerprint over (kind, op, args)."""
    payload = canonical_json({"kind": kind, "op": op, "args": args})
    return hashlib.sha256(payload).hexdigest()[:16]


def _is_external_or_sdk_frame(filename: str) -> bool:
    norm = os.path.abspath(filename)
    if norm.startswith(_SDK_DIR + os.sep) or norm == _SDK_DIR:
        return True
    lower = norm.replace("\\", "/").lower()
    if "/site-packages/" in lower or "/dist-packages/" in lower:
        return True
    return False


def compute_signature(exc: BaseException) -> tuple[str, list[dict[str, Any]]]:
    """Compute a 12-hex failure signature excluding line numbers, plus extracted frames."""
    tb_frames = traceback.extract_tb(exc.__traceback__)
    frames = [
        {
            "file": os.path.basename(frame.filename),
            "func": frame.name,
            "lineno": frame.lineno,
        }
        for frame in tb_frames
    ]

    # Compare bytecode locations only for identical compiled functions. No
    # source text, locals, or absolute paths are persisted with this evidence.
    tb = exc.__traceback__
    for frame in frames:
        if tb is None:
            break
        code = tb.tb_frame.f_code
        frame["app"] = not _is_external_or_sdk_frame(code.co_filename)
        if frame["app"]:
            frame["code_sha256"] = hashlib.sha256(marshal.dumps(code.replace(co_filename=""), 2)).hexdigest()
            frame["offset"] = tb.tb_lasti
        tb = tb.tb_next

    chosen = None
    for frame in tb_frames:
        if not _is_external_or_sdk_frame(frame.filename):
            chosen = frame
    if chosen is None and tb_frames:
        chosen = tb_frames[-1]

    file_base = os.path.basename(chosen.filename) if chosen else "unknown"
    func_name = chosen.name if chosen else "unknown"
    raw = f"{type(exc).__name__}:{file_base}:{func_name}".encode("utf-8")
    sig = hashlib.sha1(raw).hexdigest()[:12]
    return sig, frames


def compute_http5xx_signature(path: str, status_code: int) -> str:
    """Compute a deterministic signature for 5xx responses without an exception."""
    raw = f"HTTP5xx:{path}:{status_code}".encode("utf-8")
    return hashlib.sha1(raw).hexdigest()[:12]
