"""HTTP boundary adapters (RecordingTransport and ReplayTransport)."""

from __future__ import annotations

from typing import Any, Callable

import httpx
import orjson

from speedthinking.matching import boundary
from speedthinking.recorder import record_async
from speedthinking.redact import HTTP_OUT_REQ_KEEP_FIELDS, HTTP_OUT_RESP_KEEP_FIELDS, redact_data, strip_url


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
        args, _ = _build_http_args(request, replay=True)
        res = boundary("http_out", request.method, args, request=request)
        return httpx.Response(res["status_code"], content=orjson.dumps(res["body"]),
                              headers={"content-type": "application/json"}, request=request)
