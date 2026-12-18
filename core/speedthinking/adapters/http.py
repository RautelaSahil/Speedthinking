"""HTTP boundary adapters (RecordingTransport and ReplayTransport)."""

from __future__ import annotations

from contextvars import ContextVar
from typing import Any, Callable, Protocol

import httpx
import orjson

from speedthinking.events import Event, compute_fp
from speedthinking.recorder import record_async
from speedthinking.redact import HTTP_OUT_REQ_KEEP_FIELDS, HTTP_OUT_RESP_KEEP_FIELDS, redact_data, strip_url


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


def _decode_json_or_unsupported(raw: bytes) -> tuple[Any, bool]:
    if not raw:
        return None, False
    try:
        return orjson.loads(raw), False
    except Exception:
        return None, True


def _build_http_args(request: httpx.Request, *, replay: bool = False) -> tuple[dict[str, Any], bool]:
    body, unsupported = _decode_json_or_unsupported(request.content)
    # Replay fingerprints the actual call. Its inputs already came from the
    # sanitized request, and re-keying them would break cross-process equality.
    if not replay and not unsupported:
        scope = "http_out.quote.request" if request.url.path == "/quote" else "http_out.request"
        body = redact_data(body, keep_fields=HTTP_OUT_REQ_KEEP_FIELDS, scope=scope)
    args = {"method": request.method, "url": strip_url(str(request.url), replay=replay), "body": body}
    if unsupported:
        args["body_unsupported"] = True
    return args, unsupported


class RecordingTransport(httpx.AsyncBaseTransport):
    """httpx AsyncBaseTransport that records outbound HTTP interactions via common recorder."""

    def __init__(
        self,
        inner: httpx.AsyncBaseTransport,
        *,
        get_mode: Callable[[], str],
        on_recorder_error: Callable[[], None] | None = None,
    ) -> None:
        self._inner = inner
        self._get_mode = get_mode
        self._on_recorder_error = on_recorder_error

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        async def _execute() -> httpx.Response:
            return await self._inner.handle_async_request(request)

        async def _capture_result(response: httpx.Response) -> tuple[dict[str, Any] | None, bool]:
            await response.aread()
            parsed_resp, unsupported = _decode_json_or_unsupported(response.content)
            quote = request.method == "POST" and request.url.path == "/quote" and response.is_success
            scope = "http_out.quote.response" if quote else "http_out.response"
            body = redact_data(parsed_resp, keep_fields=HTTP_OUT_RESP_KEEP_FIELDS, scope=scope)
            if unsupported:
                return {"status_code": response.status_code, "body": None, "body_unsupported": True}, True
            return {"status_code": response.status_code, "body": body}, False

        return await record_async(
            mode=self._get_mode(),
            kind="http_out",
            op=request.method,
            fn=_execute,
            capture_args=lambda: _build_http_args(request),
            capture_result=_capture_result,
            on_recorder_error=self._on_recorder_error,
        )

    async def aclose(self) -> None:
        await self._inner.aclose()


class ReplayTransport(httpx.AsyncBaseTransport):
    """httpx AsyncBaseTransport that serves recorded outbound HTTP responses without IO."""

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        cursor = _replay_cursor_var.get()
        if cursor is None:
            raise RuntimeError("ReplayTransport invoked without an active ReplayCursor")

        args, _ = _build_http_args(request, replay=True)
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
