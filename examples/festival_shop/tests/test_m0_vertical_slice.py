"""M0 vertical slice regression test inside the isolated demo environment."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from pydantic import BaseModel

from delivery_mock.main import app as delivery_app
from speedthinking import STMiddleware, aclose, configure, deps
from speedthinking.events import FailureInfo, RequestRecord
from speedthinking.replay import Replayer


class _CheckoutIn(BaseModel):
    sku: str
    qty: int
    address: str | None = None


def _build_m0_http_only_demo(
    recorded: list[tuple[RequestRecord, FailureInfo | None]],
) -> STMiddleware:
    app = FastAPI(title="m0-http-only-slice")

    @app.post("/orders/checkout")
    async def checkout(body: _CheckoutIn) -> dict[str, Any]:
        resp = await deps.http.post(
            "http://127.0.0.1:9100/quote",
            json={"sku": body.sku, "qty": body.qty},
        )
        resp.raise_for_status()
        quote = resp.json()
        eta = datetime.now(timezone.utc) + timedelta(days=int(quote["eta_days"]))
        return {"sku": body.sku, "qty": body.qty, "fee": quote["fee"], "eta_iso": eta.isoformat()}

    return STMiddleware(app, on_record=lambda rec, fail: recorded.append((rec, fail)))


async def test_incident2_record_and_replay_matched() -> None:
    """Record null-ETA failure against delivery_mock, then replay offline with Matched verdict."""
    recorded: list[tuple[RequestRecord, FailureInfo | None]] = []
    delivery_transport = httpx.ASGITransport(app=delivery_app)

    try:
        async with httpx.AsyncClient(transport=delivery_transport, base_url="http://127.0.0.1:9100") as mock_client:
            fault_resp = await mock_client.post("/_fault", json={"mode": "null_eta", "delay_ms": 0})
            assert fault_resp.status_code == 200

        configure(mode="record", http_transport=delivery_transport)
        demo_asgi_app = _build_m0_http_only_demo(recorded)
        demo_transport = httpx.ASGITransport(app=demo_asgi_app, raise_app_exceptions=True)

        async with httpx.AsyncClient(transport=demo_transport, base_url="http://demo.local") as client:
            with pytest.raises(TypeError):
                await client.post(
                    "/orders/checkout",
                    json={"sku": "WINTER-BLANKET", "qty": 2, "address": "123 Snow Lane"},
                )

        assert len(recorded) == 1
        record, failure = recorded[0]
        assert failure is not None
        assert failure.exc_type == "TypeError"

        http_events = [ev for ev in record.events if ev.kind == "http_out"]
        assert len(http_events) == 1
        assert http_events[0].result == {"status_code": 200, "body": {"eta_days": None, "fee": 49}}

        req_event = next(ev for ev in record.events if ev.kind == "request")
        assert req_event.args["body"]["address"] != "123 Snow Lane"
        assert req_event.args["body"]["sku"] == "WINTER-BLANKET"

        async with httpx.AsyncClient(transport=delivery_transport, base_url="http://127.0.0.1:9100") as mock_client:
            await mock_client.post("/_fault", json={"mode": "ok", "delay_ms": 0})

        report = await Replayer(demo_asgi_app).replay(record, failure)
        assert report.verdict == "Matched"
        assert report.signature_observed == failure.signature
        assert report.consumed_events == 1
        assert report.unconsumed_events == 0
        assert report.connect_attempts == 0
        assert report.divergences == []
    finally:
        await aclose()
        configure(mode="off")
