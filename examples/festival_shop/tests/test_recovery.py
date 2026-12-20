"""Regression tests for cross-process configuration and bounded local diagnostics."""
import asyncio
import json
from types import SimpleNamespace

import httpx
import pytest

from dashboard.api.health import Health, probe
from speedthinking.store import LocalStore
from examples.festival_shop.integration import festival
from speedthinking import activity
from speedthinking.config import STConfig
from speedthinking.controller import IncidentController
from speedthinking.events import FailureInfo, RequestRecord


@pytest.mark.parametrize("mode", ["local", "aws"])
async def test_detects_same_kind_destination_mismatch(tmp_path, mode):
    def target(name):
        return activity.destination(mode, tmp_path / name, f"https://{name}.example.test/")

    payload = dict(service="Festival Shop", Recorder="Ready", SQLite="Ready", Cache="Ready",
                   delivery_match=True, destination=target("a"))
    transport = httpx.MockTransport(lambda _: httpx.Response(
        200, headers={"content-type": "application/json"},
        stream=httpx.ByteStream(json.dumps(payload).encode())))
    async with httpx.AsyncClient(transport=transport) as client:
        async def read():
            return await probe(client, *festival().services[0], expected=target("a"))
        assert (await read())["status"] == "Online"
        payload.update(destination=target("b"), delivery_match=False)
        result = await read()
        assert result["status"] == "Degraded"
        assert result["checks"]["Storage"] == result["checks"]["Delivery"] == "Mismatch"
        payload.update(destination=target("a"), delivery_match=True,
                       uploads=dict(failed=1, pending=0, published=0, error="sensitive"))
        result = await read()
        assert result["status"] == "Degraded" and "sensitive" not in str(result)


def test_activity_omits_secrets_and_bounds_history(monkeypatch, tmp_path, capsys):
    secret = "PRIVATE-CANARY"
    monkeypatch.delenv("ST_BACKGROUND", raising=False)
    stream = activity.Activity("shop", tmp_path)
    monkeypatch.setattr(activity, "current", stream)
    try:
        record = SimpleNamespace(req="r-012", status_code=500, exc_type=secret, started_ns=1, ended_ns=2,
            dropped_events=0, events=[
                SimpleNamespace(kind="request", args=dict(path="/orders/checkout", headers=secret, body=secret)),
                SimpleNamespace(kind="http_out", args=dict(url=f"https://{secret}/quote"),
                                result=dict(body=dict(eta_days=None, customer=secret)))])
        activity.request_finished(record)
        for _ in range(105):
            activity.log("suppressed", req=secret)
        assert len(stream.recent) == 100
    finally:
        stream.close()
    for output in ((tmp_path / "shop.log").read_text(), capsys.readouterr().err):
        assert "reason=missing_eta" in output and "req=r-012" in output
        assert secret not in output


async def test_capture_decisions_and_logging_failure(monkeypatch):
    events = []
    class Writer:
        def write(self, job):
            return 123

    class Trace:
        def emit(self, name, **fields):
            events.append((name, fields))
            if name == "request":
                raise OSError("simulated log failure")

    monkeypatch.setattr(activity, "current", Trace())
    recorder = IncidentController(STConfig(post_max_requests=1), Writer())
    def fail(n):
        req = f"r-{n:03d}"
        recorder.emit(RequestRecord(req=req, started_ns=1, ended_ns=2),
                      FailureInfo(req=req, exc_type="TypeError", signature="same"))
    try:
        fail(1)
        fail(2)
        fail(3)
        await asyncio.wait_for(recorder.idle.wait(), 2)
        fail(4)
        assert recorder.recorded == 4
        assert [fields["reason"] for name, fields in events if name == "suppressed"] == ["pending","cooldown"]
        assert {"triggered", "failure_merged", "published"} <= {name for name, _ in events}
    finally:
        await recorder.aclose()


def test_public_activity_is_bounded_and_excludes_unknown_data(tmp_path, monkeypatch):
    monkeypatch.setenv("ST_BACKGROUND", "1")
    stream = activity.Activity("shop", tmp_path)
    monkeypatch.setattr(activity, "current", stream)
    try:
        stream.emit("request", eta="null", req="r-001", calls="auth,db,http_out")
        stream.emit("archive_saved", req="r-001", incident="ST-01020304")
        for _ in range(110):
            stream.emit("request", status=200)
        stream.emit("request", status=500, req="r-002", route="/PRIVATE",
                    failure="PRIVATE", headers="PRIVATE", calls="auth,PRIVATE")
        stream.emit("PRIVATE")
        events = activity.snapshot("shop")
        assert len(events) <= 50
        assert {e["event"] for e in events} == {"archive_saved", "request"}
        assert any(e.get("eta") == "null" for e in events)
        assert events[-1]["req"] == "r-002"
        assert "PRIVATE" not in json.dumps(events)
        assert not activity.snapshot("delivery")
        assert not activity.project(events, "shop", "000000000000")
    finally:
        stream.close()


async def test_health_keeps_history_offline_and_resets_on_restart(tmp_path, monkeypatch):
    health = Health(festival(), LocalStore(tmp_path))
    instance = "0123456789ab"
    event = dict(at="2026-12-20T14:24:29.889+00:00", instance=instance, seq=1,
                 service="shop", event="triggered", req="r-001", headers="PRIVATE")
    payload = dict(service="Festival Shop", instance=instance, Recorder="Capturing", SQLite="Ready",
                   Cache="Ready", destination=health.target, remaining_ms=12000, activity=[event])
    def respond(request):
        if request.url.port != 8000 or not payload:
            raise httpx.ConnectError("offline")
        return httpx.Response(200, headers={"content-type": "application/json"},
                              stream=httpx.ByteStream(json.dumps(payload).encode()))
    client = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: client(transport=httpx.MockTransport(respond), **kw))
    active = await health.snapshot()
    assert "PRIVATE" not in json.dumps(active)
    assert active["activity"][0]["event"] == "triggered"
    assert active["services"][0]["recorder"]["remaining_ms"] == 12000
    original = payload.copy()
    payload.clear()
    offline = await health.snapshot()
    shop = offline["services"][0]
    assert shop["status"] == "Offline" and shop["recorder"] is None and not shop["checks"]
    assert shop["seen"] == active["services"][0]["seen"]
    assert offline["activity"] == active["activity"]
    payload.update(original, instance="abcdef012345", Recorder="Ready", remaining_ms=0)
    restarted = await health.snapshot()
    assert restarted["activity"] == []
    assert restarted["services"][0]["recorder"]["instance"] == "abcdef012345"
