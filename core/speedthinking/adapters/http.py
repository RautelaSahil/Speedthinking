"""HTTP boundary adapters (RecordingTransport and ReplayTransport)."""

from __future__ import annotations

import time
from contextvars import ContextVar
from typing import Any, Protocol

import httpx
import orjson

from speedthinking.context import get_staging, is_in_recorder, next_ord, recorder_guard
from speedthinking.events import Event, compute_fp
from speedthinking.redact import HTTP_RESULT_KEEP_FIELDS, redact_data, strip_url


class ReplayCursorProtocol(Protocol):
    """Protocol for a single-request replay boundary cursor."""

    req_id: str

    def consume(self, kind: str, op: str, fp: str) -> Event: ...


_replay_cursor_var: ContextVar[ReplayCursorProtocol | None] = ContextVar("st_replay_cursor", default=None)


def set_replay_cursor(cursor: ReplayCursorProtocol | None) -> Any:
    """Bind a replay cursor for the current async context."""
    return _replay_cursor_var.set(cursor)


def reset_replay_cursor(token: Any) -> None:
    """Restore the previous replay cursor contextvar."""
    _replay_cursor_var.reset(token)


def _decode_json_or_none(raw: bytes) -> Any:
    if not raw:
        return None
    try:
        return orjson.loads(raw)
    except Exception:
        return raw.decode("utf-8", errors="replace")


def _build_http_args(request: httpx.Request) -> dict[str, Any]:
    raw_body = request.content
    parsed_body = _decode_json_or_none(raw_body)
    redacted_body = redact_data(parsed_body) if parsed_body is not None else None
    return {
        "method": request.method,
        "url": strip_url(str(request.url)),
        "body": redacted_body,
    }


class RecordingTransport(httpx.AsyncBaseTransport):
    """httpx AsyncBaseTransport that records outbound HTTP interactions."""

    def __init__(self, inner: httpx.AsyncBaseTransport) -> None:
        self._inner = inner

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        staging = get_staging()
        if is_in_recorder() or staging is None:
            return await self._inner.handle_async_request(request)

        t_ns = time.time_ns()
        start_perf = time.perf_counter_ns()
        args = _build_http_args(request)
        fp = compute_fp("http_out", request.method, args)

        recorded_error: dict[str, Any] | None = None
        recorded_result: dict[str, Any] | None = None

        try:
            response = await self._inner.handle_async_request(request)
            await response.aread()
            parsed_resp = _decode_json_or_none(response.content)
            recorded_result = {
                "status_code": response.status_code,
                "body": redact_data(parsed_resp, keep_fields=HTTP_RESULT_KEEP_FIELDS)
                if parsed_resp is not None
                else None,
            }
            return response
        except Exception as exc:
            recorded_error = {
                "type": f"{type(exc).__module__}.{type(exc).__qualname__}",
                "msg": None,
            }
            raise
        finally:
            dur_us = (time.perf_counter_ns() - start_perf) // 1000
            try:
                with recorder_guard():
                    event = Event(
                        seq=len(staging),
                        req="",  # populated by middleware when finalizing RequestRecord
                        ord=next_ord("http_out"),
                        phase="incident",
                        kind="http_out",
                        op=request.method,
                        args=args,
                        result=recorded_result,
                        error=recorded_error,
                        t_ns=t_ns,
                        dur_us=dur_us,
                        fp=fp,
                    )
                    staging.append(event)
            except Exception:
                pass

    async def aclose(self) -> None:
        await self._inner.aclose()


class ReplayTransport(httpx.AsyncBaseTransport):
    """httpx AsyncBaseTransport that serves recorded outbound HTTP responses without IO."""

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        cursor = _replay_cursor_var.get()
        if cursor is None:
            raise RuntimeError("ReplayTransport invoked without an active ReplayCursor")

        args = _build_http_args(request)
        fp = compute_fp("http_out", request.method, args)
        event = cursor.consume("http_out", request.method, fp)

        if event.error is not None:
            exc_type_name = str(event.error.get("type", "httpx.RequestError"))
            if "ReadTimeout" in exc_type_name:
                raise httpx.ReadTimeout("replayed timeout", request=request)
            raise httpx.RequestError(f"replayed error: {exc_type_name}", request=request)

        res = event.result or {}
        status_code = int(res.get("status_code", 200))
        body = res.get("body")
        if body is None:
            content = b""
            headers = {}
        elif isinstance(body, (dict, list)):
            content = orjson.dumps(body)
            headers = {"content-type": "application/json"}
        else:
            content = str(body).encode("utf-8")
            headers = {"content-type": "text/plain"}

        return httpx.Response(
            status_code=status_code,
            content=content,
            headers=headers,
            request=request,
        )
