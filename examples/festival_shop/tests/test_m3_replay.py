"""Record genuine incident archives through the full ASGI shop."""
import asyncio
import json
import hashlib
from contextlib import ExitStack
from pathlib import Path
import subprocess
import sys
from time import perf_counter
from unittest.mock import patch

import httpx
import pytest

from delivery_mock.main import app as delivery
from demo_app.main import app
from demo_app.checkout import DiscountExpiredError
from demo_app.seed import seed_database
from speedthinking import aclose, configure, startup
from speedthinking.adapters.cache import TTLCache
from speedthinking.config import STConfig
from speedthinking.package import load_package
from speedthinking.replay import replay
from speedthinking.runtime import _state, get_sink, issue_demo_token


async def capture(folder, incident, *, late_coupon=False):
    db = folder / "shop.db"
    seed_database(str(db), coupon_expires_at=1001.0)
    cfg = STConfig(mode="record", pre_window_s=0.02, post_window_s=0.02,
                   spool_dir=str(folder), app_version="unknown", demo_generated_order_ids=late_coupon)
    mock = httpx.ASGITransport(app=delivery)
    configure(config=cfg, db_path=str(db), cache=TTLCache(), http_transport=mock,
              jwt_secret="test-only-secret-for-recording-12345")
    token = issue_demo_token(sub="user-1", role="customer")
    startup()
    try:
        await asyncio.sleep(cfg.pre_window_s)
        async with httpx.AsyncClient(transport=mock, base_url="http://delivery") as service:
            await service.post("/_fault", json={"mode": "ok" if incident == 1 else "null_eta"})
            try:
                transport = httpx.ASGITransport(app=app, raise_app_exceptions=True)
                async with httpx.AsyncClient(transport=transport, base_url="http://shop") as client:
                    payload = {"sku": "WINTER-BLANKET", "qty": 1}
                    if incident == 1:
                        payload["coupon"] = "WINTER25"
                    with patch.object(_state._rec_clock, "_inner") as clock:
                        clock.now.side_effect = [1000.0, 1002.5]
                        with pytest.raises(DiscountExpiredError if incident == 1 else TypeError):
                            await client.post("/orders/checkout", json=payload,
                                              headers={"authorization": "Bearer " + token})
            finally:
                await service.post("/_fault", json={"mode": "ok"})
        for _ in range(100):
            if get_sink().stats["published"]:
                break
            await asyncio.sleep(0.02)
        assert get_sink().stats["published"] == 1, get_sink().stats
        if late_coupon:
            import sqlite3
            with ExitStack() as stack:
                conn = sqlite3.connect(db)
                stack.callback(conn.close)
                assert conn.execute("select stock from products").fetchone() == (5,)
                assert conn.execute("select count(*) from orders").fetchone() == (0,)
        archive, = folder.glob("ST-*.tar.gz")
        return archive
    finally:
        await aclose()
        configure(config=STConfig())
        db.unlink()


async def measured_run(path, scope="trigger"):
    # Track accidental real calls even if the handler catches their exceptions.
    touches = []

    def forbidden(*args, **kwargs):
        touches.append("live dependency")
        raise AssertionError("real dependency called")

    with ExitStack() as guards:
        for name, methods in (
            ("_real_db", ("query", "execute", "transaction")),
            ("_real_cache", ("get", "set", "delete")),
            ("_real_clock", ("now", "monotonic")),
            ("_real_auth", ("verify",)), ("_real_rand", ("hex", "random")),
        ):
            obj = getattr(_state, name)
            if obj is not None:
                for method in methods:
                    guards.enter_context(patch.object(obj, method, forbidden))
        guards.enter_context(patch("httpx.AsyncHTTPTransport.handle_async_request", forbidden))
        start = perf_counter()
        result = await replay(path, app=app, scope=scope)
        elapsed = round(1000*(perf_counter()-start), 3)
    assert not touches
    return result.model_dump(), elapsed


def check(report, count, line):
    assert report["verdict"] == "Matched", report
    assert report["execution_started"] and report["location_verified"]
    assert report["observed_line"] == line == report["expected_line"]
    assert report["signature_expected"] == report["signature_observed"]
    assert report["consumed_events"] == count and report["unconsumed_events"] == 0
    assert report["connect_attempts"] == report["db_attempts"] == 0
    assert not report["divergences"]


@pytest.mark.parametrize("incident", [2, 1])
async def test_repeatability(tmp_path, incident):
    path = await capture(tmp_path, incident)
    before = hashlib.sha256(path.read_bytes()).digest()
    package = load_package(path)
    events = package.trigger.events
    assert package.coverage["skipped_pre"] == package.coverage["skipped_post"] == []
    clocks = [e.result["value"] for e in events if e.kind == "clock"]
    quote, = [e for e in events if e.kind == "http_out"]
    frame = package.failure.frames[-1]
    assert frame["func"] == "checkout_order"
    source = (Path(__file__).parents[1] / "demo_app" / "checkout.py").read_text()
    failing_line = source.splitlines()[frame["lineno"]-1]
    if incident == 1:
        expiry = next(e.result["rows"][0]["expires_at"] for e in events
                      if e.kind == "db" and "coupons" in e.args["sql"])
        assert clocks[0] < expiry < clocks[1] and "raise DiscountExpiredError" in failing_line
        assert package.failure.exc_type == "DiscountExpiredError"
    else:
        assert quote.result["body"]["eta_days"] is None and 'int(quote["eta_days"])' in failing_line
        assert package.failure.exc_type == "TypeError"
    count = 8 if incident == 1 else 7
    times = []
    for _ in range(20):
        report, elapsed = await measured_run(path)
        check(report, count, frame["lineno"])
        times.append(elapsed)
    script = """
import asyncio, json, sys
sys.path.insert(0, 'tests')
from test_m3_replay import measured_run
print(json.dumps(asyncio.run(measured_run(sys.argv[1]))))
"""
    child = subprocess.run([sys.executable, "-c", script, str(path)], cwd=Path(__file__).parents[1],
                           capture_output=True, text=True, timeout=30)
    assert child.returncode == 0, child.stderr
    report, fresh_time = json.loads(child.stdout)
    check(report, count, frame["lineno"])
    assert hashlib.sha256(path.read_bytes()).digest() == before
    assert list(tmp_path.glob("*.tar.gz")) == [path] and not (tmp_path / "shop.db").exists()
    print(f"Incident {incident}: {count} calls, 20/20 ms={times}, fresh 1/1 ms={fresh_time}")
