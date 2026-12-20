"""Independent check of effects that replay can only propose."""
from contextlib import closing
import sqlite3
from unittest.mock import patch
from importlib.util import module_from_spec, spec_from_file_location

import httpx
import pytest
from fastapi import HTTPException

from delivery_mock.main import app as delivery
from demo_app.seed import seed_database
from scenarios.build import build
from speedthinking import aclose, configure
from speedthinking.adapters.cache import TTLCache
from speedthinking.config import STConfig
from speedthinking.runtime import _state, issue_demo_token


@pytest.mark.parametrize("scenario", [1, 2, 3])
async def test_fixed_checkout_real_writes(tmp_path, scenario):
    build(tmp_path, "fixed")
    spec = spec_from_file_location("fixed_checkout", tmp_path / "demo_app" / "checkout.py")
    checkout = module_from_spec(spec)
    spec.loader.exec_module(checkout)
    db = str(tmp_path / "live.db")
    seed_database(db, coupon_expires_at=1001.0)
    cache = TTLCache()
    sku = "WINTER-BLANKET"
    key = "stock:" + sku
    service = httpx.ASGITransport(app=delivery)
    configure(config=STConfig(), db_path=db, cache=cache, http_transport=service,
              jwt_secret="test-only-secret-for-checkout-tests")
    try:
        auth = checkout.require_auth("Bearer " + issue_demo_token(sub="u-cust-1", role="customer"))
        if scenario == 3:
            cache.set(key, 5, 300)
            with closing(sqlite3.connect(db)) as conn:
                conn.execute("update products set stock = 0")
                conn.commit()
        async with httpx.AsyncClient(transport=service, base_url="http://delivery") as mock:
            await mock.post("/_fault", json={"mode": "null_eta" if scenario == 2 else "ok"})
            try:
                with patch.object(_state._real_clock, "now", side_effect=[1000.0, 1002.5]):
                    order = checkout.checkout_order(auth_res=auth, sku=sku, qty=1,
                                                     coupon="WINTER25" if scenario == 1 else None,
                                                     delivery_url="http://delivery")
                    if scenario == 3:
                        with pytest.raises(HTTPException) as caught:
                            await order
                        assert caught.value.status_code == 409
                        assert cache.get(key) is None
                    elif scenario == 2:
                        assert (await order).status_code == 502
                    else:
                        assert (await order)["total"] == 75
                        assert cache.get(key) == 4
            finally:
                await mock.post("/_fault", json={"mode": "ok"})
        with closing(sqlite3.connect(db)) as conn:
            assert conn.execute("select stock from products").fetchone()[0] == {1: 4, 2: 5, 3: 0}[scenario]
            assert conn.execute("select total from orders").fetchall() == ([(75.0,)] if scenario == 1 else [])
    finally:
        await aclose()
        configure(config=STConfig())
