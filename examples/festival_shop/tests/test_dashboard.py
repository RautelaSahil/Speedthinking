"""Dashboard contracts using a real archive and interleaved storefront traffic."""
import asyncio
import io
import json
import os
import tarfile

import httpx
import pytest

import storefront
from examples.festival_shop.integration import festival
from dashboard.api.main import create_app
from dashboard.api.history import History
from delivery_mock.main import app as delivery
from speedthinking import configure
from speedthinking.config import STConfig
from speedthinking.runtime import get_sink
from speedthinking.store import LocalStore
from speedthinking.jobs import launch
from speedthinking.verification import JobError
from test_m4_incident3 import capture

BASE = "http://127.0.0.1:8100"


def test_rehearsal_timing(monkeypatch):
    monkeypatch.delenv("ST_PRE_WINDOW_S", raising=False)
    monkeypatch.delenv("ST_POST_WINDOW_S", raising=False)
    cfg = storefront.demo_config()
    assert (cfg.pre_window_s, cfg.post_window_s) == (300, 20)
    assert (STConfig().pre_window_s, STConfig().post_window_s) == (30, 15)
    cache = storefront.ShopCache()
    now = 0
    monkeypatch.setattr(cache, "_now", lambda: now)
    cache.set("stock:WINTER-BLANKET", 5, 300)
    now = 7199
    assert cache.get("stock:WINTER-BLANKET") == 5
    now = 7200
    assert cache.get("stock:WINTER-BLANKET") is None


async def test_storefront_bypasses_recording(tmp_path, monkeypatch):
    monkeypatch.setenv("ST_SPOOL_DIR", str(tmp_path))
    monkeypatch.setenv("ST_PRE_WINDOW_S", "1")
    monkeypatch.setenv("ST_POST_WINDOW_S", "1")
    real = storefront.prepare
    monkeypatch.setattr(storefront, "prepare", lambda: real(tmp_path))
    monkeypatch.setattr(storefront, "STATE", tmp_path)
    monkeypatch.setattr(storefront, "configure",
                        lambda **kw: configure(http_transport=httpx.ASGITransport(app=delivery), **kw))
    assert not storefront.bypass(dict(type="http", method="GET", path="/static-other"))
    from demo_app.main import fastapi_app
    storefront.prepare()
    try:
        async with fastapi_app.router.lifespan_context(fastapi_app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=storefront.app, raise_app_exceptions=False),
                                         base_url="http://127.0.0.1:8000") as c:
                assert (await c.get("/ui/bootstrap")).status_code == 403
                boot = await c.get("/ui/bootstrap", headers={"x-shop-ui": "1"})
                assert boot.headers["cache-control"] == "no-store"
                user = {"authorization": "Bearer " + boot.json()["token"]}
                admin = {"authorization": "Bearer " + (tmp_path / "admin-token.txt").read_text()}
                import base64
                claims = json.loads(base64.urlsafe_b64decode(admin["authorization"].split(".")[1]+"==="))
                import time
                assert 7190 < claims["exp"] - time.time() <= 7201
                item = dict(sku="WINTER-BLANKET")
                assert (await c.get("/health")).json()["Recorder"] == "Warming up"
                await asyncio.sleep(1.55)
                idle = (await c.get("/health")).json()
                assert idle["Recorder"] == "Ready" and idle["recorded"] == 0 and idle["last_recorded"] is None
                assert (await c.get("/products/WINTER-BLANKET")).json()["stock"] == 5
                assert (await c.get("/")).status_code == 200
                assert (await c.post("/admin/inventory/adjust", headers=admin,
                                     json=dict(item, delta=-5))).status_code == 200
                for path in ["/static/blanket.svg", "/health"]:
                    assert (await c.get(path)).status_code in (200, 204)
                    health = (await c.get("/health")).json()
                    assert health["Recorder"] == ("Ready" if path.startswith("/static") else "Capturing")
                    assert health["recorded"] == (2 if path.startswith("/static") else 3)
                    assert health["SQLite"] == health["Cache"] == "Ready"
                    assert (await c.post("/orders/checkout", headers=user, json=dict(item, qty=2))).status_code == 500
                await c.get("/favicon.ico")
                await c.get("/ui/bootstrap", headers={"x-shop-ui": "1"})
                assert (await c.post("/admin/cache/refresh", headers=admin, json=item)).json()["stock"] == 0
                assert (await c.post("/orders/checkout", headers=user, json=dict(item, qty=2))).status_code == 409
                await asyncio.sleep(1.05)
                await asyncio.wait_for(get_sink().idle.wait(), 4)
                store = LocalStore(tmp_path)
                name, = store.list_ids()
                pkg = store.inspect(name, "interval")
                assert len(pkg.steps) == 6 and pkg.coverage["faithful"]
                with tarfile.open(store._path(name)) as tar:
                    raw = b"".join(tar.extractfile(m).read() for m in tar)
                    assert boot.json()["token"].encode() not in raw
                    assert admin["authorization"][7:].encode() not in raw
                from dashboard.api.evidence import inspect
                assert [r["count"] for r in inspect(store, name)["requests"]] == [3, 4, 9, 9, 4, 4]
    finally:
        configure(config=STConfig())


def clone(path, name, timestamp):
    target = path.parent / (name + ".tar.gz")
    with tarfile.open(path) as src, tarfile.open(target, "w:gz", format=tarfile.USTAR_FORMAT) as out:
        for member in src:
            body = src.extractfile(member).read()
            member.name = name + "/" + member.name.split("/")[1]
            if member.name.endswith("manifest.json"):
                body = json.dumps(dict(json.loads(body), created_at=timestamp, incident_id=name)).encode()
            if member.name.endswith("failure.json"):
                body = json.dumps(dict(json.loads(body), msg_sanitized="CANARY_TOKEN")).encode()
            member.size = len(body)
            out.addfile(member, io.BytesIO(body))
    return target


async def test_cursor_corrupt_privacy(tmp_path):
    source = await capture(tmp_path)
    for n in (1, 3, 2):
        clone(source, f"ST-{n:08d}", "2099-01-01T00:00:00+00:00")
    (tmp_path / "ST-00000000.tar.gz").write_bytes(b"corrupt")
    store = LocalStore(tmp_path)
    page = store.list_summaries(2)
    assert [r["incident"] for r in page["items"]] == ["ST-00000003", "ST-00000002"]
    clone(source, "ST-00000004", "2099-01-02T00:00:00+00:00")
    second = store.list_summaries(4, page["cursor"])["items"]
    assert second[0]["incident"] == "ST-00000001" and second[-1]["status"] == "Incomplete"
    app = create_app(store, tmp_path, festival())
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=BASE) as client:
        req = store.inspect("ST-00000002").trigger.req
        for route in ["incidents", "incidents/ST-00000002", f"incidents/ST-00000002/requests/{req}"]:
            r = await client.get("/api/" + route)
            assert r.status_code == 200
            assert all(word not in r.text for word in ("CANARY", "authorization", "params", "user_id", "claims"))
        assert (await client.get("/api/incidents/ST-00000000")).status_code == 422


async def test_jobs(tmp_path, monkeypatch):
    source = await capture(tmp_path)
    store = LocalStore(tmp_path)
    app = create_app(store, tmp_path, festival())
    async with app.router.lifespan_context(app), httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url=BASE) as client:
        meta = (await client.get("/api/builds")).json()
        incident = source.name[:-7]
        endpoint = "/api/incidents/" + incident + "/runs"
        sha = store.list_summaries()["items"][0]["digest"]
        body = dict(build="original", digest=sha, source=meta["builds"]["original"], scope="interval")
        assert (await client.post(endpoint, json=body)).status_code == 403
        client.headers.update({"origin": BASE, "x-st-session": meta["session"]})
        for change in [dict(build="x:app"), dict(sandbox=False), dict(profile="../policy"), dict(path="CANARY")]:
            res = await client.post(endpoint, json={**body, **change})
            assert res.status_code == 422 and "CANARY" not in res.text
        assert (await client.post(endpoint, json={**body, "digest": "0"*64})).status_code == 409
        with pytest.raises(JobError, match="changed"):
            await launch(store, incident, app.state.jobs.builds["original"], expected=("0"*64, body["source"], None))
        release = asyncio.Event()

        async def hold(*args, **kwargs):
            await release.wait()
            raise JobError("CANARY")

        monkeypatch.setattr("speedthinking.jobs.launch", hold)
        first = await client.post(endpoint, json=body)
        assert first.status_code == 202
        assert (await client.post(endpoint, json=body)).json()["id"] == first.json()["id"]
        body.update(scope="trigger", assertion=meta["assertions"]["inventory"])
        for build, status in [("wrong", 202), ("fixed", 429)]:
            body.update(build=build, source=meta["builds"][build])
            assert (await client.post(endpoint, json=body)).status_code == status
        release.set()
        for _ in range(50):
            if app.state.jobs.pending == 0:
                break
            await asyncio.sleep(.01)
        assert "CANARY" not in (tmp_path / "runs.json").read_text()
        assert len(History(tmp_path / "runs.json").rows) == 2


def test_atomic_history(tmp_path, monkeypatch):
    path = tmp_path / "runs.json"
    history = History(path)
    for n in range(51):
        history.append(dict(id=str(n), incident="ST-00000000", state="failed", build="original", digest="a"*64))
    assert len(History(path).rows) == 50 and History(path).rows[-1]["id"] == "1"
    before = path.read_bytes()
    def denied(*args):
        raise PermissionError
    monkeypatch.setattr(os, "replace", denied)
    history.append(history.rows[0])
    assert history.warning and path.read_bytes() == before


async def test_delivery_console():
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=delivery), base_url="http://delivery") as c:
        from delivery_mock.main import quotes
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=quotes), base_url="http://delivery") as live:
            assert (await live.get("/")).status_code == 404
            assert (await live.post("/_fault", json={"mode":"null_eta"})).status_code == 404
            assert (await live.post("/quote", json={"sku":"WINTER-BLANKET","qty":2})).json()["eta_days"] == 3
        try:
            for mode, eta, label in [("null_eta", None, "Missing ETA"), ("slow", 3, "Slow response"), ("ok", 3, "Normal")]:
                result = await c.post("/_fault", json={"mode": mode, "delay_ms": int(mode == "slow")})
                assert result.status_code == 200
                assert (await c.get("/health")).json()["Quote mode"] == label
                assert (await c.post("/quote", json={"sku": "WINTER-BLANKET", "qty": 2})).json()["eta_days"] == eta
        finally:
            await c.post("/_fault", json={"mode": "ok"})


async def test_standalone_workspace(tmp_path, monkeypatch):
    source = await capture(tmp_path)
    monkeypatch.setattr("dashboard.api.health.finch_status", lambda: "Unavailable")
    app = create_app(LocalStore(tmp_path), tmp_path)
    async with app.router.lifespan_context(app), httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url=BASE) as client:
        status = (await client.get("/api/workspace")).json()
        assert status["storage"] == "Readable" and status["services"] == []
        assert not (await client.get("/api/builds")).json()["builds"]
        info = (await client.get("/api/incidents/" + source.name[:-7])).json()
        assert info["original"] is None and info["profile"] is None
        assert all(row["path"] == "Other route" for row in info["requests"])
        assert all(not call["data"] for row in info["requests"] for call in row["calls"])


async def test_workspace_probes():
    from dashboard.api.health import probe
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=delivery)) as c:
        shop, quotes = [await probe(c, *spec) for spec in festival().services]
        assert shop["status"] == "Unverified" and not shop["checks"]
        assert quotes["status"] == "Online" and quotes["checks"] == {"Quote mode": "Normal"}
    def offline(request):
        raise httpx.ConnectError("offline")
    async with httpx.AsyncClient(transport=httpx.MockTransport(offline)) as c:
        assert (await probe(c, *festival().services[1]))["status"] == "Offline"
