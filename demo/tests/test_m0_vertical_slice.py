"""End-to-end M0 vertical slice test inside the isolated demo environment."""

from __future__ import annotations

import httpx
import pytest

from delivery_mock.main import app as delivery_app
from demo_app.main import app as demo_asgi_app
from demo_app.main import recorded_incidents
from speedthinking import configure
from speedthinking.replay import Replayer


async def test_incident2_record_and_replay_matched() -> None:
    """Record null-ETA failure against delivery_mock, then replay offline with Matched verdict."""
    recorded_incidents.clear()

    # Use ASGITransport directly to drive delivery_mock in-process over httpx,
    # keeping the test deterministic and port-free while exercising the real FastAPI routes.
    delivery_transport = httpx.ASGITransport(app=delivery_app)

    # 1. Trigger fault on delivery_mock: eta_days -> None
    async with httpx.AsyncClient(transport=delivery_transport, base_url="http://127.0.0.1:9100") as mock_client:
        fault_resp = await mock_client.post("/_fault", json={"mode": "null_eta", "delay_ms": 0})
        assert fault_resp.status_code == 200

    # 2. Record failing checkout request in demo_app
    configure(mode="record", http_transport=delivery_transport)
    demo_transport = httpx.ASGITransport(app=demo_asgi_app, raise_app_exceptions=True)

    async with httpx.AsyncClient(transport=demo_transport, base_url="http://demo.local") as client:
        with pytest.raises(TypeError):
            await client.post(
                "/orders/checkout",
                json={
                    "sku": "WINTER-BLANKET",
                    "qty": 2,
                    "address": "123 Snow Lane",
                },
            )

    assert len(recorded_incidents) == 1
    record, failure = recorded_incidents[0]
    assert failure is not None
    assert failure.exc_type == "TypeError"

    # Verify the delivery_mock null_eta response was captured as an http_out event.
    http_events = [ev for ev in record.events if ev.kind == "http_out"]
    assert len(http_events) == 1
    assert http_events[0].result == {
        "status_code": 200,
        "body": {"eta_days": None, "fee": 49},
    }

    # Verify address was redacted in the recorded inbound request event.
    req_event = next(ev for ev in record.events if ev.kind == "request")
    assert req_event.args["body"]["address"] != "123 Snow Lane"
    assert req_event.args["body"]["sku"] == "WINTER-BLANKET"

    # 3. Reset delivery_mock back to ok, proving replay does NOT touch delivery_mock at all.
    async with httpx.AsyncClient(transport=delivery_transport, base_url="http://127.0.0.1:9100") as mock_client:
        await mock_client.post("/_fault", json={"mode": "ok", "delay_ms": 0})

    # 4. Replay the recorded incident through the unmodified demo_app
    report = await Replayer(demo_asgi_app).replay(record, failure)
    assert report.verdict == "Matched"
    assert report.signature_observed == failure.signature
    assert report.consumed_events == 1
    assert report.unconsumed_events == 0
    assert report.connect_attempts == 0
    assert report.divergences == []
