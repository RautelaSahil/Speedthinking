"""Mock external delivery quote service supporting fault injection."""

from __future__ import annotations

import asyncio
from typing import Literal

from fastapi import FastAPI
from pydantic import BaseModel

app = FastAPI(title="delivery-mock")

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
    return dict(_fault_state)


@app.post("/quote")
async def quote(_: QuoteRequest) -> dict[str, object]:
    """Return a delivery quote, optionally injecting configured faults."""
    delay_ms = int(_fault_state.get("delay_ms", 0))
    if delay_ms > 0:
        await asyncio.sleep(delay_ms / 1000.0)

    mode = _fault_state.get("mode", "ok")
    if mode == "null_eta":
        return {"eta_days": None, "fee": 49}
    return {"eta_days": 3, "fee": 49}
