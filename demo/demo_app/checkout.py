"""Checkout business logic and domain errors for festival-shop."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from fastapi import HTTPException

from speedthinking import deps
from speedthinking.adapters.auth import AuthResult


class DiscountExpiredError(RuntimeError):
    """Raised when a coupon expires mid-checkout (Incident 1)."""


class InventoryStateError(RuntimeError):
    """Raised when stale cache allows checkout past zero DB stock (Incident 3)."""


def require_auth(authorization: str | None) -> AuthResult:
    """Validate Bearer token through deps.auth."""
    if not authorization or not authorization.lower().startswith("bearer "):
        raise HTTPException(status_code=401, detail="missing_bearer_token")
    token = authorization.split(" ", 1)[1].strip()
    auth_res = deps.auth.verify(token)
    if not auth_res.valid:
        raise HTTPException(status_code=401, detail="invalid_or_expired_token")
    return auth_res


async def checkout_order(
    *,
    auth_res: AuthResult,
    sku: str,
    qty: int,
    coupon: str | None,
    delivery_url: str,
) -> dict[str, Any]:
    """Execute checkout touching auth, clock, cache, db, http, and rand boundaries."""
    if qty <= 0:
        raise HTTPException(status_code=400, detail="invalid_qty")

    t0 = deps.clock.now()

    pct = 0.0
    coupon_exp: float | None = None
    if coupon:
        rows = deps.db.query(
            "SELECT code, pct, expires_at FROM coupons WHERE code = ?",
            (coupon,),
        )
        if not rows:
            raise HTTPException(status_code=404, detail="coupon_not_found")
        pct = float(rows[0]["pct"])
        coupon_exp = float(rows[0]["expires_at"])
        if coupon_exp < t0:
            raise DiscountExpiredError(f"coupon expired at t0")

    cache_key = f"stock:{sku}"
    cached_stock = deps.cache.get(cache_key)
    prod_rows = deps.db.query(
        "SELECT stock, price, version FROM products WHERE sku = ?",
        (sku,),
    )
    if not prod_rows:
        raise HTTPException(status_code=404, detail="product_not_found")
    price = float(prod_rows[0]["price"])
    if cached_stock is None:
        cached_stock = int(prod_rows[0]["stock"])
        deps.cache.set(cache_key, cached_stock, 300.0)

    if int(cached_stock) < qty:
        raise HTTPException(status_code=409, detail="out_of_stock")

    # Borrow runtime-owned shared HTTP client (no per-request close).
    resp = await deps.http.post(
        f"{delivery_url}/quote",
        json={"sku": sku, "qty": qty},
    )
    resp.raise_for_status()
    quote = resp.json()

    t1 = deps.clock.now()
    if coupon_exp is not None and coupon_exp < t1:
        raise DiscountExpiredError("coupon expired before quote completed")

    # Incident 2: fails with TypeError when delivery_mock returns eta_days: null.
    eta = datetime.fromtimestamp(t1, tz=timezone.utc) + timedelta(days=int(quote["eta_days"]))

    total = round(price * qty * (1.0 - pct / 100.0), 2)
    user_id = str(auth_res.claims.get("sub", ""))

    with deps.db.transaction():
        updated = deps.db.execute(
            "UPDATE products SET stock = stock - ? WHERE sku = ? AND stock >= ?",
            (qty, sku, qty),
        )
        if updated == 0:
            raise InventoryStateError("stock mismatch")

        order_id = f"ord-{deps.rand.hex(4)}"
        deps.db.execute(
            "INSERT INTO orders (id, user_id, sku, qty, total, created_at) VALUES (?, ?, ?, ?, ?, ?)",
            (order_id, user_id, sku, qty, total, t1),
        )

    deps.cache.set(cache_key, int(cached_stock) - qty, 300.0)

    return {
        "order_id": order_id,
        "sku": sku,
        "qty": qty,
        "fee": quote["fee"],
        "total": total,
        "eta_iso": eta.isoformat(),
    }
