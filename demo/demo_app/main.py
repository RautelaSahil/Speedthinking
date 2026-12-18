"""Minimal M0 FastAPI demo app wrapped with Speedthinking STMiddleware."""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from typing import Any

from fastapi import FastAPI
from pydantic import BaseModel

from speedthinking import STMiddleware, deps
from speedthinking.events import FailureInfo, RequestRecord

DELIVERY_URL = os.getenv("ST_DELIVERY_URL", "http://127.0.0.1:9100")

recorded_incidents: list[tuple[RequestRecord, FailureInfo | None]] = []

fastapi_app = FastAPI(title="festival-shop")


class CheckoutRequest(BaseModel):
    """Checkout input body for M0 incident 2."""

    sku: str
    qty: int
    coupon: str | None = None
    address: str | None = None


@fastapi_app.post("/orders/checkout")
async def checkout(body: CheckoutRequest) -> dict[str, Any]:
    """Fetch delivery quote via deps.http and compute ETA (triggers TypeError on null eta_days)."""
    async with deps.http as client:
        resp = await client.post(
            f"{DELIVERY_URL}/quote",
            json={"sku": body.sku, "qty": body.qty},
        )
    resp.raise_for_status()
    quote = resp.json()

    # Incident 2: fails with TypeError when delivery_mock returns eta_days: null.
    eta = datetime.now(timezone.utc) + timedelta(days=int(quote["eta_days"]))
    return {
        "sku": body.sku,
        "qty": body.qty,
        "fee": quote["fee"],
        "eta_iso": eta.isoformat(),
    }


def _on_record(record: RequestRecord, failure: FailureInfo | None) -> None:
    recorded_incidents.append((record, failure))


app = STMiddleware(fastapi_app, on_record=_on_record)
