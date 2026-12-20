"""M0b end-to-end tests for all 5 festival-shop endpoints under ST_MODE=record."""

from __future__ import annotations

from pathlib import Path

import httpx
import pytest

from delivery_mock.main import app as delivery_app
from demo_app.checkout import InventoryStateError
from demo_app.main import app as demo_asgi_app
from demo_app.main import demo_sink, init_demo_runtime
from demo_app.seed import seed_database
from speedthinking import aclose, configure
from speedthinking.adapters.cache import TTLCache
from speedthinking.config import STConfig
from speedthinking.events import canonical_json


async def test_all_demo_endpoints_record_events_in_memory(tmp_path: Path) -> None:
    """Serve all 5 festival-shop endpoints with ST_MODE=record and verify recorded boundary events."""
    db_path = str(tmp_path / "shop.db")
    seed_database(db_path)
    demo_sink.clear()

    delivery_transport = httpx.ASGITransport(app=delivery_app)
    init_demo_runtime(db_path=db_path, seed=False)
    configure(
        config=STConfig(mode="record"),
        http_transport=delivery_transport,
        db_path=db_path,
        jwt_secret="festival-demo-secret-key-32-bytes",
        cache=TTLCache(),
        sink=demo_sink,
    )

    try:
        async with httpx.AsyncClient(transport=delivery_transport, base_url="http://127.0.0.1:9100") as mock_client:
            await mock_client.post("/_fault", json={"mode": "ok", "delay_ms": 0})

        demo_transport = httpx.ASGITransport(app=demo_asgi_app, raise_app_exceptions=True)
        async with httpx.AsyncClient(transport=demo_transport, base_url="http://demo.local") as client:
            # 1. Login customer and admin
            cust_login = await client.post("/login", json={"email": "alice@festival.example", "password": "winter-pass"})
            assert cust_login.status_code == 200
            cust_token = cust_login.json()["access_token"]

            admin_login = await client.post("/login", json={"email": "admin@festival.example", "password": "winter-pass"})
            assert admin_login.status_code == 200
            admin_token = admin_login.json()["access_token"]

            # 2. GET /products/{sku}: miss -> DB -> cache set, then cache hit
            p1 = await client.get("/products/WINTER-BLANKET")
            assert p1.status_code == 200
            assert p1.json()["source"] == "db"

            p2 = await client.get("/products/WINTER-BLANKET")
            assert p2.status_code == 200
            assert p2.json()["source"] == "cache"

            # 3. POST /orders/checkout (happy path touching all 6 boundaries)
            co = await client.post(
                "/orders/checkout",
                headers={"authorization": f"Bearer {cust_token}"},
                json={"sku": "WINTER-BLANKET", "qty": 1, "coupon": "WINTER25", "address": "123 Snow Lane"},
            )
            assert co.status_code == 200
            assert co.json()["total"] == 75.0

            # 4. POST /admin/inventory/adjust (planted bug: leaves stale cache at 4 while DB drops to 0)
            adj = await client.post(
                "/admin/inventory/adjust",
                headers={"authorization": f"Bearer {admin_token}"},
                json={"sku": "WINTER-BLANKET", "delta": -4},
            )
            assert adj.status_code == 200

            # Checkout now sees stale cache 4, fails DB conditional update -> InventoryStateError
            with pytest.raises(InventoryStateError):
                await client.post(
                    "/orders/checkout",
                    headers={"authorization": f"Bearer {cust_token}"},
                    json={"sku": "WINTER-BLANKET", "qty": 2},
                )

            # 5. POST /admin/cache/refresh -> recovers cache to 0, next checkout returns 409
            ref = await client.post(
                "/admin/cache/refresh",
                headers={"authorization": f"Bearer {admin_token}"},
                json={"sku": "WINTER-BLANKET"},
            )
            assert ref.status_code == 200
            assert ref.json()["stock"] == 0

            co_after = await client.post(
                "/orders/checkout",
                headers={"authorization": f"Bearer {cust_token}"},
                json={"sku": "WINTER-BLANKET", "qty": 1},
            )
            assert co_after.status_code == 409

        items = demo_sink.items()
        assert len(items) == 9

        # Verify /login excluded password and raw JWT from memory sink.
        login_raw = canonical_json(items[0][0].model_dump()).decode("utf-8")
        assert "winter-pass" not in login_raw
        assert cust_token not in login_raw

        # Verify happy-path checkout captured all 6 boundary kinds.
        checkout_rec, checkout_fail = items[4]
        assert checkout_fail is None and not checkout_rec.incomplete
        subject = next(e.result["claims"]["sub"] for e in checkout_rec.events if e.kind == "auth")
        insert = next(e for e in checkout_rec.events if e.args.get("sql", "").startswith("insert into orders"))
        assert subject == insert.args["params"][1] and subject.startswith("id_")
        kinds = {ev.kind for ev in checkout_rec.events}
        assert {"request", "auth", "clock", "db", "cache", "http_out", "rand", "response"}.issubset(kinds)
        assert cust_token not in canonical_json(checkout_rec.model_dump()).decode("utf-8")

        # Verify Incident 3 trigger captured InventoryStateError + db rollback.
        inc3_rec, inc3_fail = items[6]
        adjustment, _ = items[5]
        request = next(e for e in adjustment.events if e.kind == "request")
        update = next(e for e in adjustment.events if e.kind == "db" and e.op == "execute")
        assert request.args["body"]["delta"] == update.args["params"][0] == -4
        assert not adjustment.incomplete and not inc3_rec.incomplete
        assert inc3_fail is not None and inc3_fail.exc_type == "InventoryStateError"
        db_ops = [ev.op for ev in inc3_rec.events if ev.kind == "db"]
        assert "begin" in db_ops and "rollback" in db_ops
    finally:
        await aclose()
        configure(mode="off")
