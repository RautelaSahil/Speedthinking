"""Pure ASGI STMiddleware for capturing request, response, and exception events."""

from __future__ import annotations

import itertools
import time
from typing import Any, Awaitable, Callable

import orjson

from speedthinking.context import enter_request, exit_request, get_staging, next_ord, recorder_guard
from speedthinking.events import Event, FailureInfo, RequestRecord, compute_fp, compute_signature
from speedthinking.redact import filter_headers, redact_data, strip_url
from speedthinking.runtime import get_mode

ASGIApp = Callable[[dict[str, Any], Callable[[], Awaitable[dict[str, Any]]], Callable[[dict[str, Any]], Awaitable[None]]], Awaitable[None]]
OnRecordCallback = Callable[[RequestRecord, FailureInfo | None], None]

MAX_BODY_BYTES = 64 * 1024


def _decode_body(raw: bytes) -> Any:
    if not raw:
        return None
    try:
        return orjson.loads(raw)
    except Exception:
        return raw.decode("utf-8", errors="replace")


class STMiddleware:
    """Pure ASGI middleware wrapping an application to record request intervals."""

    def __init__(self, app: ASGIApp, on_record: OnRecordCallback | None = None) -> None:
        self.app = app
        self.on_record = on_record
        self._req_counter = itertools.count(1)
        self.recorder_errors = 0

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") != "http" or get_mode() != "record":
            await self.app(scope, receive, send)
            return

        req_id = f"r-{next(self._req_counter):03d}"
        tokens = enter_request(req_id)
        started_ns = time.time_ns()

        method = scope.get("method", "GET")
        path = scope.get("path", "/")
        headers_filtered, had_auth = filter_headers(scope.get("headers", []))

        req_body_chunks: list[bytes] = []
        req_body_size = 0
        req_emitted = False

        resp_status: int | None = None
        resp_body_chunks: list[bytes] = []
        resp_body_size = 0

        def _emit_request_event() -> None:
            nonlocal req_emitted
            if req_emitted:
                return
            req_emitted = True
            with recorder_guard():
                staging = get_staging()
                if staging is None:
                    return
                raw = b"".join(req_body_chunks)
                parsed = _decode_body(raw)
                args = {
                    "method": method,
                    "path": strip_url(f"http://app{path}") if "?" in path else path,
                    "headers": headers_filtered,
                    "had_auth": had_auth,
                    "body": redact_data(parsed) if parsed is not None else None,
                }
                event = Event(
                    seq=0,
                    req=req_id,
                    ord=next_ord("request"),
                    phase="incident",
                    kind="request",
                    op=method,
                    args=args,
                    t_ns=started_ns,
                    dur_us=0,
                    fp=compute_fp("request", method, args),
                )
                staging.insert(0, event)

        async def wrapped_receive() -> dict[str, Any]:
            nonlocal req_body_size
            message = await receive()
            if message.get("type") == "http.request":
                chunk = message.get("body", b"")
                if chunk and req_body_size < MAX_BODY_BYTES:
                    take = chunk[: MAX_BODY_BYTES - req_body_size]
                    req_body_chunks.append(take)
                    req_body_size += len(take)
                if not message.get("more_body", False):
                    try:
                        _emit_request_event()
                    except Exception:
                        self.recorder_errors += 1
            return message

        async def wrapped_send(message: dict[str, Any]) -> None:
            nonlocal resp_status, resp_body_size
            msg_type = message.get("type")
            if msg_type == "http.response.start":
                resp_status = int(message.get("status", 200))
            elif msg_type == "http.response.body":
                chunk = message.get("body", b"")
                if chunk and resp_body_size < MAX_BODY_BYTES:
                    take = chunk[: MAX_BODY_BYTES - resp_body_size]
                    resp_body_chunks.append(take)
                    resp_body_size += len(take)
            await send(message)

        caught_exc: Exception | None = None
        try:
            await self.app(scope, wrapped_receive, wrapped_send)
        except Exception as exc:
            caught_exc = exc
            raise
        finally:
            ended_ns = time.time_ns()
            try:
                _emit_request_event()
                with recorder_guard():
                    staging = get_staging() or []
                    if caught_exc is not None:
                        sig, frames = compute_signature(caught_exc)
                        exc_event = Event(
                            seq=len(staging),
                            req=req_id,
                            ord=next_ord("exception"),
                            phase="incident",
                            kind="exception",
                            op="raise",
                            args={"exc_type": type(caught_exc).__name__},
                            error={"type": type(caught_exc).__name__, "msg": None},
                            t_ns=ended_ns,
                            dur_us=(ended_ns - started_ns) // 1000,
                            fp=compute_fp("exception", "raise", {"exc_type": type(caught_exc).__name__}),
                        )
                        staging.append(exc_event)
                        failure: FailureInfo | None = FailureInfo(
                            signature=sig,
                            exc_type=type(caught_exc).__name__,
                            msg_sanitized=None,
                            frames=frames,
                            req=req_id,
                            status_code=500,
                        )
                    else:
                        parsed_resp = _decode_body(b"".join(resp_body_chunks))
                        resp_event = Event(
                            seq=len(staging),
                            req=req_id,
                            ord=next_ord("response"),
                            phase="incident",
                            kind="response",
                            op="send",
                            args={"status_code": resp_status or 200},
                            result={"body": redact_data(parsed_resp) if parsed_resp is not None else None},
                            t_ns=ended_ns,
                            dur_us=(ended_ns - started_ns) // 1000,
                            fp=compute_fp("response", "send", {"status_code": resp_status or 200}),
                        )
                        staging.append(resp_event)
                        failure = None

                    for idx, ev in enumerate(staging):
                        ev.seq = idx
                        ev.req = req_id

                    record = RequestRecord(
                        req=req_id,
                        phase="incident",
                        started_ns=started_ns,
                        ended_ns=ended_ns,
                        events=list(staging),
                        had_auth=had_auth,
                        status_code=500 if caught_exc is not None else resp_status,
                        exc_type=type(caught_exc).__name__ if caught_exc is not None else None,
                    )
                    if self.on_record is not None:
                        self.on_record(record, failure)
            except Exception:
                self.recorder_errors += 1
            finally:
                exit_request(tokens)
