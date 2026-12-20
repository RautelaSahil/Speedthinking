"""Inventory interval through the actual shop and local archive writer."""
import asyncio
import hashlib
import json
import sys
import subprocess
from test_m3_replay import measured_run
import tarfile
from pathlib import Path

import httpx
import pytest

from delivery_mock.main import app as delivery
from demo_app.main import app
from demo_app.checkout import InventoryStateError
from demo_app.seed import seed_database
from speedthinking import aclose, configure, startup
from speedthinking.adapters.cache import TTLCache
from speedthinking.config import STConfig
from speedthinking.runtime import get_sink, issue_demo_token


async def capture(folder, *, expected_error=InventoryStateError):
    db = folder / "shop.db"
    seed_database(str(db))
    cfg = STConfig(mode="record", pre_window_s=1, post_window_s=1,
                   spool_dir=str(folder), app_version="test")
    service = httpx.ASGITransport(app=delivery)
    configure(config=cfg, db_path=str(db), cache=TTLCache(), http_transport=service,
              jwt_secret="test-only-secret-for-inventory-12345")
    admin = {"authorization": "Bearer " + issue_demo_token(sub="admin", role="admin")}
    user = {"authorization": "Bearer " + issue_demo_token(sub="buyer", role="customer")}
    item = {"sku": "WINTER-BLANKET"}
    checkout = dict(item, qty=2)
    startup()
    try:
        async with httpx.AsyncClient(transport=service, base_url="http://delivery") as mock:
            await mock.post("/_fault", json={"mode": "ok"})
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://shop") as c:
            await asyncio.sleep(cfg.pre_window_s)
            assert (await c.get("/products/WINTER-BLANKET")).json()["stock"] == 5
            assert (await c.post("/admin/inventory/adjust", headers=admin, json=dict(item, delta=-5))).status_code == 200
            for _ in range(2):
                with pytest.raises(expected_error):
                    await c.post("/orders/checkout", headers=user, json=checkout)
            assert (await c.post("/admin/cache/refresh", headers=admin, json=item)).json()["stock"] == 0
            response = await c.post("/orders/checkout", headers=user, json=checkout)
            assert response.status_code == 409 and response.json()["detail"] == "out_of_stock"
        await asyncio.sleep(cfg.post_window_s + 0.05)
        await asyncio.wait_for(get_sink().idle.wait(), 3)
        archive, = folder.glob("*.tar.gz")
        return archive
    finally:
        await aclose()
        configure(config=STConfig())
        db.unlink()


def read(path):
    with tarfile.open(path) as tar:
        return {m.name.split("/")[-1]: tar.extractfile(m).read() for m in tar}


async def test_interval(tmp_path):
    path = await capture(tmp_path)
    data = read(path)
    report = json.loads(data["capture-report.json"])
    assert report["faithful"]
    ids = [t["req"] for t in report["timings"]]
    events = [json.loads(line) for line in data["events.jsonl"].splitlines()]
    groups = [[e for e in events if e["req"] == req] for req in ids]
    assert [t["phase"] for t in report["timings"]] == ["pre", "pre", "incident", "post", "post", "post"]
    assert json.loads(data["failure.json"])["repeat_count"] == 1
    assert groups[0][0]["result"]["hit"] is False
    assert groups[0][2]["args"]["value"] == 5
    assert groups[1][3]["args"]["params"][0] == -5
    for group in groups[2:4]:
        assert group[3]["result"]["value"] == 5
        assert group[4]["result"]["rows"][0]["stock"] == 0
        assert group[8]["result"]["rowcount"] == 0 and group[9]["op"] == "rollback"
    assert groups[4][2]["op"] == "delete" and groups[4][4]["args"]["value"] == 0
    assert groups[5][3]["result"] == {"hit": True, "value": 0}
    assert groups[5][-1]["args"]["status_code"] == 409

    def check(result):
        assert result["verdict"] == "Matched", result
        assert result["trigger_matched"] and result["location_verified"]
        assert result["executed"] == ids and not result["unexecuted"]
        rows = result["requests"]
        assert [r["consumed_events"] for r in rows] == [3, 4, 9, 9, 4, 4]
        assert [r["observed_status"] for r in rows] == [200, 200, None, None, 200, 409]
        assert rows[5]["comparison_coverage"] == "status_only"
        assert rows[2]["observed_exception"] == rows[3]["observed_exception"] == "InventoryStateError"
        assert rows[2]["signature_observed"] == rows[3]["signature_observed"] == result["signature_expected"]
        assert result["consumed_events"] == 33 and result["unconsumed_events"] == 0
        assert not result["divergences"] and result["connect_attempts"] == result["db_attempts"] == 0

    digest = hashlib.sha256(path.read_bytes()).digest()
    times = []
    for _ in range(20):
        result, elapsed = await measured_run(path, "interval")
        check(result)
        times.append(elapsed)
    script = """
import asyncio, json, sys
sys.path.insert(0, 'tests')
from test_m3_replay import measured_run
print(json.dumps(asyncio.run(measured_run(sys.argv[1], 'interval'))))
"""
    child = subprocess.run([sys.executable, "-c", script, str(path)], cwd=Path(__file__).parents[1],
                           capture_output=True, text=True, timeout=30)
    assert child.returncode == 0, child.stderr
    result, elapsed = json.loads(child.stdout)
    check(result)
    assert hashlib.sha256(path.read_bytes()).digest() == digest
    assert list(tmp_path.glob("*.tar.gz")) == [path] and not (tmp_path / "shop.db").exists()
    print(f"Incident 3: 33 calls, 20/20 ms={times}, fresh 1/1 ms={elapsed}")
