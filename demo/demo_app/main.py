"""Full M0b FastAPI demo app (festival-shop) wrapped with Speedthinking STMiddleware."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel

from demo_app.checkout import checkout_order, require_auth
from demo_app.seed import seed_database
from speedthinking import STMiddleware, aclose, configure, deps, startup
from speedthinking.events import FailureInfo, RequestRecord
from speedthinking.runtime import _state, issue_demo_token
from speedthinking.sinks import MemorySink

DELIVERY_URL = os.getenv("ST_DELIVERY_URL", "http://127.0.0.1:9100")
DEFAULT_DB_PATH = os.getenv("ST_DEMO_DB", "shop.db")
DEFAULT_JWT_SECRET = os.getenv("ST_JWT_SECRET", "festival-demo-secret-key-32-bytes")

demo_sink = MemorySink(max_records=128, max_bytes=16 * 1024 * 1024)
recorded_incidents: list[tuple[RequestRecord, FailureInfo | None]] = []


class LoginRequest(BaseModel):
    """Login request (not replayable; password check is in-app)."""

    email: str
    password: str


class CheckoutRequest(BaseModel):
    """Checkout input body."""

    sku: str
    qty: int
    coupon: str | None = None
    address: str | None = None


class InventoryAdjustRequest(BaseModel):
    """Admin inventory adjustment body."""

    sku: str
    delta: int


class CacheRefreshRequest(BaseModel):
    """Admin cache refresh body."""

    sku: str


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    """Initialize and cleanly tear down Speedthinking runtime resources."""
    if _state._real_db is None:
        should_seed = os.getenv("ST_DEMO_SEED", "1") == "1" or not os.path.exists(DEFAULT_DB_PATH)
        init_demo_runtime(seed=should_seed)
    startup()
    try:
        yield
    finally:
        await aclose()


fastapi_app = FastAPI(title="festival-shop", lifespan=lifespan)


@fastapi_app.post("/login")
def login(body: LoginRequest) -> dict[str, str]:
    """Issue an HS256 JWT after verifying password in-app (not replayable)."""
    rows = deps.db.query(
        "SELECT id, email, name, role FROM users WHERE email = ?",
        (body.email,),
    )
    if not rows or body.password != "winter-pass":
        raise HTTPException(status_code=401, detail="invalid_credentials")
    user = rows[0]
    token = issue_demo_token(sub=str(user["id"]), role=str(user["role"]))
    return {"access_token": token, "token_type": "bearer"}


@fastapi_app.get("/products/{sku}")
def get_product(sku: str) -> dict[str, Any]:
    """Cache-first product stock read."""
    cache_key = f"stock:{sku}"
    cached = deps.cache.get(cache_key)
    if cached is not None:
        return {"sku": sku, "stock": int(cached), "source": "cache"}

    rows = deps.db.query(
        "SELECT stock, price, version FROM products WHERE sku = ?",
        (sku,),
    )
    if not rows:
        raise HTTPException(status_code=404, detail="product_not_found")
    stock = int(rows[0]["stock"])
    deps.cache.set(cache_key, stock, 300.0)
    return {
        "sku": sku,
        "stock": stock,
        "price": float(rows[0]["price"]),
        "source": "db",
    }


@fastapi_app.post("/orders/checkout")
async def checkout(
    body: CheckoutRequest,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    """Authenticated order checkout endpoint."""
    auth_res = require_auth(authorization)
    return await checkout_order(
        auth_res=auth_res,
        sku=body.sku,
        qty=body.qty,
        coupon=body.coupon,
        delivery_url=DELIVERY_URL,
    )


@fastapi_app.post("/admin/inventory/adjust")
def admin_inventory_adjust(
    body: InventoryAdjustRequest,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    """Adjust DB stock without invalidating cache (planted bug for Incident 3)."""
    auth_res = require_auth(authorization)
    if auth_res.claims.get("role") != "admin":
        raise HTTPException(status_code=403, detail="admin_required")

    with deps.db.transaction():
        updated = deps.db.execute(
            "UPDATE products SET stock = stock + ? WHERE sku = ?",
            (body.delta, body.sku),
        )
    if updated == 0:
        raise HTTPException(status_code=404, detail="product_not_found")
    return {"sku": body.sku, "delta": body.delta}


@fastapi_app.post("/admin/cache/refresh")
def admin_cache_refresh(
    body: CacheRefreshRequest,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    """Recovery action: delete stale cache entry and repopulate from DB."""
    auth_res = require_auth(authorization)
    if auth_res.claims.get("role") != "admin":
        raise HTTPException(status_code=403, detail="admin_required")

    cache_key = f"stock:{body.sku}"
    deps.cache.delete(cache_key)
    rows = deps.db.query("SELECT stock FROM products WHERE sku = ?", (body.sku,))
    if not rows:
        raise HTTPException(status_code=404, detail="product_not_found")
    stock = int(rows[0]["stock"])
    deps.cache.set(cache_key, stock, 300.0)
    return {"sku": body.sku, "stock": stock}


def init_demo_runtime(
    *,
    db_path: str = DEFAULT_DB_PATH,
    jwt_secret: str = DEFAULT_JWT_SECRET,
    seed: bool = False,
) -> None:
    """Configure runtime for standalone Uvicorn or test execution."""
    if seed:
        seed_database(db_path)
    configure(
        db_path=db_path,
        jwt_secret=jwt_secret,
        sink=demo_sink,
    )


def _on_record(record: RequestRecord, failure: FailureInfo | None) -> None:
    recorded_incidents.append((record, failure))


app = STMiddleware(fastapi_app, sink=demo_sink, on_record=_on_record)
