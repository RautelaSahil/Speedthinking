"""Mock external delivery quote service supporting fault injection."""

from __future__ import annotations

import asyncio
from typing import Literal

from fastapi import FastAPI, Request
from speedthinking import activity
from pydantic import BaseModel

# The live demo exposes only a normal quote and health. Faults are test fixtures.
quotes = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
app = FastAPI(title="delivery-test-fixture")
MODES = {"ok": "Normal", "null_eta": "Missing ETA", "slow": "Slow response"}


@quotes.get("/health")
@app.get("/health")
async def health(events: bool = False):
    result = {"service": "Delivery service", "Quote mode": MODES[_fault_state["mode"]], **_fault_state}
    if events and activity.current:
        result.update(instance=activity.current.instance, activity=activity.snapshot("delivery"))
    return result

_fault_state: dict[str, object] = {
    "mode": "ok",
    "delay_ms": 0,
}


class FaultConfig(BaseModel):
    """Fault configuration posted to /_fault."""

    mode: Literal["ok", "null_eta", "slow"] = "ok"
    delay_ms: int = 0


class QuoteRequest(BaseModel):
    """Delivery quote payload."""

    sku: str
    qty: int


@app.post("/_fault")
async def set_fault(cfg: FaultConfig) -> dict[str, object]:
    """Configure fault injection mode for subsequent /quote calls."""
    _fault_state["mode"] = cfg.mode
    _fault_state["delay_ms"] = cfg.delay_ms
    activity.log("delivery_mode", mode=cfg.mode)
    return dict(_fault_state)


@quotes.post("/quote")
@app.post("/quote")
async def quote(_: QuoteRequest, request: Request) -> dict[str, object]:
    """Return a delivery quote, optionally injecting configured faults."""
    mode = _fault_state["mode"]
    delay_ms = int(_fault_state.get("delay_ms", 0))
    if delay_ms > 0:
        await asyncio.sleep(delay_ms / 1000.0)

    activity.log("quote", mode=mode, source="preview" if request.headers.get("x-st-preview") == "1" else "client")
    if mode == "null_eta":
        return {"eta_days": None, "fee": 49}
    return {"eta_days": 3, "fee": 49}
