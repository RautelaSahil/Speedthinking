"""Full shop and delivery service, with a real timer and local publication."""
import asyncio
import hashlib
import json
import tarfile

import httpx
import pytest

from delivery_mock.main import app as delivery
from demo_app.main import app
from demo_app.seed import seed_database
from speedthinking import aclose, configure, startup
from speedthinking.adapters.cache import TTLCache
from speedthinking.config import STConfig
from speedthinking.runtime import get_sink, issue_demo_token


@pytest.mark.parametrize("login, retry", [(False, False), (True, False), (False, True)])
async def test_local_incident(tmp_path, login, retry):
    db = str(tmp_path / "shop.db")
    seed_database(db)
    transport = httpx.ASGITransport(app=delivery)
    # The recovery checkout commits a real SQLite transaction. Allow scheduling
    # and disk latency while still requiring both requests before timer expiry.
    cfg = STConfig(mode="record", pre_window_s=0.25, post_window_s=1.0 if retry else 0.1,
                   spool_dir=str(tmp_path / "spool"), app_version="demo-test")
    configure(config=cfg, cache=TTLCache(), db_path=db, http_transport=transport,
              jwt_secret="test-only-private-key-for-shop-12345")
    token = issue_demo_token(sub="u-cust-1", role="customer")
    startup()
    controller = get_sink()
    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://delivery") as mock:
            await mock.post("/_fault", json={"mode": "null_eta"})
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://shop") as c:
                    await asyncio.sleep(cfg.pre_window_s)
                    if login:
                        result = await c.post("/login", json={"email": "alice@festival.example",
                                                              "password": "winter-pass"})
                        token = result.json()["access_token"]
                    assert (await c.get("/products/WINTER-BLANKET")).status_code == 200
                    headers = {"Authorization": f"Bearer {token}"}
                    payload = {"sku": "WINTER-BLANKET", "qty": 1, "address": "CANARY_ADDRESS"}
                    for _ in range(1 + int(retry)):
                        with pytest.raises(TypeError):
                            await c.post("/orders/checkout", headers=headers, json=payload)
                    assert controller.window
                    expected = controller.window.trigger.failure
                    if retry:
                        await mock.post("/_fault", json={"mode": "ok"})
                        assert (await c.post("/orders/checkout", headers=headers, json=payload)).status_code == 200
                    # No more traffic. Poll only the filesystem.
                    for _ in range(250):
                        if list((tmp_path / "spool").glob("*.tar.gz")):
                            break
                        await asyncio.sleep(0.01)
                    await asyncio.wait_for(controller.idle.wait(), 2)
            finally:
                await mock.post("/_fault", json={"mode": "ok"})
        assert controller.stats["published"] == 1, controller.stats
        path, = (tmp_path / "spool").glob("*.tar.gz")
        prefix = path.name.removesuffix(".tar.gz") + "/"
        with tarfile.open(path) as tar:
            assert all(m.isfile() for m in tar)
            files = {m.name: tar.extractfile(m).read() for m in tar}
        assert set(files) == {prefix+n for n in ("manifest.json", "events.jsonl", "failure.json", "capture-report.json")}
        for secret in (token, "CANARY_ADDRESS", "winter-pass", "alice@festival.example", "u-cust-1"):
            assert secret.encode() not in b"".join(files.values())
        manifest = json.loads(files[prefix+"manifest.json"])
        raw = files[prefix+"events.jsonl"]
        assert hashlib.sha256(raw).hexdigest() == manifest["events_sha256"]
        events = [json.loads(line) for line in raw.splitlines()]
        assert [e["seq"] for e in events] == list(range(len(events)))
        assert [e["req"] for e in events if e["kind"] == "request"] == manifest["requests"]
        incident = [e for e in events if e["phase"] == "incident"]
        assert {e["req"] for e in incident} == {manifest["trigger_req"]}
        quote, = [e for e in incident if e["kind"] == "http_out"]
        assert quote["result"]["body"]["eta_days"] is None
        failure = json.loads(files[prefix+"failure.json"])
        assert failure["signature"] == expected.signature and failure["exc_type"] == "TypeError"
        assert failure["repeat_count"] == int(retry)
        report = json.loads(files[prefix+"capture-report.json"])
        assert report["pre"]["retained"] == 1 + int(login)
        assert report["post"]["retained"] == 2 * int(retry)
        assert report["faithful"] == report["interval_complete"] == report["repro_inputs_complete"] == (not login)
        print("bytes", path.stat().st_size, "latency_ms", controller.stats["last_latency_ms"],
              "peak_accounted", controller.budget.peak)
    finally:
        await aclose()
        configure(config=STConfig())
    assert not controller.budget.refs
