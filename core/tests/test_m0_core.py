"""Pure-ASGI unit tests for core M0 vertical slice (zero FastAPI dependency)."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from speedthinking import STMiddleware, aclose, configure, deps
from speedthinking.events import FailureInfo, RequestRecord
from speedthinking.replay import Replayer


def _make_pure_asgi_app(
    recorded: list[tuple[RequestRecord, FailureInfo | None]],
    *,
    mutate_skip_http: bool = False,
    mutate_wrong_body: bool = False,
) -> STMiddleware:
    async def raw_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        chunks: list[bytes] = []
        while True:
            msg = await receive()
            chunks.append(msg.get("body", b""))
            if not msg.get("more_body", False):
                break
        payload = json.loads(b"".join(chunks) or b"{}")

        if not mutate_skip_http:
            http_body = {"sku": "WRONG" if mutate_wrong_body else payload["sku"], "qty": payload["qty"]}
            resp = await deps.http.post("http://delivery.test/quote?secret=123", json=http_body)
            quote = resp.json()
            _ = int(quote["eta_days"])

        body = json.dumps({"ok": True}).encode("utf-8")
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"content-type", b"application/json")],
            }
        )
        await send({"type": "http.response.body", "body": body})

    return STMiddleware(raw_app, on_record=lambda rec, fail: recorded.append((rec, fail)))


async def test_m0_pure_asgi_record_and_replay_matched() -> None:
    recorded: list[tuple[RequestRecord, FailureInfo | None]] = []

    async def mock_delivery(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"eta_days": None, "fee": 49})

    configure(mode="record", http_transport=httpx.MockTransport(mock_delivery))
    app = _make_pure_asgi_app(recorded)

    try:
        transport = httpx.ASGITransport(app=app, raise_app_exceptions=True)
        async with httpx.AsyncClient(transport=transport, base_url="http://app.test") as client:
            with pytest.raises(TypeError):
                await client.post(
                    "/orders/checkout",
                    headers={"authorization": "Bearer secret-jwt", "content-type": "application/json"},
                    json={"sku": "WINTER-BLANKET", "qty": 1, "email": "alice@example.com", "password": "pw"},
                )

        assert len(recorded) == 1
        record, failure = recorded[0]
        assert failure is not None
        assert failure.exc_type == "TypeError"
        assert record.had_auth is True

        req_event = next(ev for ev in record.events if ev.kind == "request")
        assert "authorization" not in req_event.args["headers"]
        assert "password" not in req_event.args["body"]
        assert req_event.args["body"]["email"] != "alice@example.com"
        assert req_event.args["body"]["email"].endswith("@example.test")

        http_event = next(ev for ev in record.events if ev.kind == "http_out")
        assert http_event.args["url"] == "http://delivery.test/quote"

        report = await Replayer(app).replay(record, failure)
        assert report.verdict == "Matched"
        assert report.signature_observed == failure.signature
        assert report.consumed_events == 1
        assert report.unconsumed_events == 0
        assert report.connect_attempts == 0
        assert report.divergences == []
    finally:
        await aclose()
        configure(mode="off")


async def test_m0_replay_detects_divergence_on_mutated_handler() -> None:
    recorded: list[tuple[RequestRecord, FailureInfo | None]] = []

    async def mock_delivery(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"eta_days": None, "fee": 49})

    configure(mode="record", http_transport=httpx.MockTransport(mock_delivery))
    app = _make_pure_asgi_app(recorded)

    try:
        transport = httpx.ASGITransport(app=app, raise_app_exceptions=True)
        async with httpx.AsyncClient(transport=transport, base_url="http://app.test") as client:
            with pytest.raises(TypeError):
                await client.post("/orders/checkout", json={"sku": "WINTER-BLANKET", "qty": 1})

        record, failure = recorded[0]
        assert failure is not None

        mutated_skip = _make_pure_asgi_app([], mutate_skip_http=True)
        report_skip = await Replayer(mutated_skip).replay(record, failure)
        assert report_skip.verdict == "Diverged"
        assert report_skip.unconsumed_events == 1

        mutated_args = _make_pure_asgi_app([], mutate_wrong_body=True)
        report_args = await Replayer(mutated_args).replay(record, failure)
        assert report_args.verdict == "Diverged"
        assert len(report_args.divergences) == 1
    finally:
        await aclose()
        configure(mode="off")
