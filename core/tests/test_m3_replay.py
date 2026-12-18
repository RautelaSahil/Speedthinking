"""M3 tests driven by actual M2 archives, including state and fault injection."""
from __future__ import annotations

import asyncio
import hashlib
import io
import json
import socket
import sqlite3
import tarfile

import httpx
import pytest

from speedthinking import STMiddleware, aclose, configure, deps, report_exception, startup
from speedthinking.config import STConfig
from speedthinking.adapters.http import ReplayTransport
from speedthinking.context import RequestSession
from speedthinking.events import compute_fp
from speedthinking.redact import mask_shape
from speedthinking.matching import scope_var
from speedthinking.replay import replay
from speedthinking.runtime import _state, get_sink


class Handler:
    action = "normal"

    async def __call__(self, scope, receive, send):
        while (await receive()).get("more_body", False):
            pass
        if self.action in ("report", "associated"):
            report_exception(ValueError("private"))
        if self.action == "cancel":
            self.entered.set()
            await asyncio.Event().wait()
        if self.action == "skip":
            raise TypeError
        if self.action == "reorder":
            deps.rand.hex(2)
        if self.action == "swallow":
            try:
                deps.cache.get("stock:WRONG")
            except BaseException:
                pass
        if self.action == "socket":
            with socket.socket() as sock:
                try:
                    sock.connect(("127.0.0.1", 1))
                except Exception:
                    pass
        deps.clock.now()
        deps.rand.hex(2)
        if self.action == "extra":
            deps.clock.now()
        if self.action in ("ok", "report", "status", "wrong_status"):
            status = {"status": 503, "wrong_status": 502}.get(self.action, 200)
            await send({"type": "http.response.start", "status": status})
            await send({"type": "http.response.body", "body": b"{}"})
            return
        if self.action == "different":
            _ = None + 1
        int(None)


async def send_request(app, status=None):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://shop") as c:
        if status:
            assert (await c.post("/orders/checkout", json={})).status_code == status
        else:
            with pytest.raises(TypeError):
                await c.post("/orders/checkout", json={})


@pytest.fixture
async def live(tmp_path):
    cfg = STConfig(mode="record", pre_window_s=0, post_window_s=0, cooldown_s=0,
                   spool_dir=str(tmp_path), app_version="unknown")
    configure(config=cfg)
    startup()
    try:
        yield get_sink()
    finally:
        await aclose()
        configure(config=STConfig())


@pytest.fixture
async def archive(live, tmp_path):
    handler = Handler()
    app = STMiddleware(handler)
    await send_request(app)
    await asyncio.wait_for(live.idle.wait(), 2)
    path, = tmp_path.glob("*.tar.gz")
    return path, handler, app


def mutate(path, change):
    with tarfile.open(path) as tar:
        root = tar.getnames()[0].split("/")[0]
        members = {m.name.split("/")[-1]: tar.extractfile(m).read() for m in tar}
    manifest = json.loads(members["manifest.json"])
    failure = json.loads(members["failure.json"])
    report = json.loads(members["capture-report.json"])
    events = [json.loads(line) for line in members["events.jsonl"].splitlines()]
    if change == "schema":
        manifest["schema_version"] = "2.0"
    elif change == "reference":
        manifest["trigger_req"] = "r-404"
    elif change == "order":
        events.reverse()
    elif change == "ordinal":
        events[1]["ord"] = 5
    elif change == "fingerprint":
        events[1]["fp"] = "0"*16
    elif change == "boolean":
        events[1]["seq"] = True
    elif change == "shape":
        events[2]["result"]["value"] = "x"
    elif change == "path":
        events[0]["args"]["path"] = "https://elsewhere.invalid/"
        events[0]["fp"] = compute_fp("request", "POST", events[0]["args"])
    elif change == "partial":
        report.update(faithful=False, interval_complete=False, post_loss={"admission": 1})
    elif change == "trimmed":
        report.update(faithful=False, interval_complete=False, repro_inputs_complete=False, trimmed_pre=1)
        failure["trimmed_signatures"] = {"000000000000": 1}
    elif change == "login":
        events[0]["args"].update(path="/login", body_excluded=True, body=None)
        events[0]["fp"] = compute_fp("request", "POST", events[0]["args"])
    elif change == "contradiction":
        report["retained"]["dropped_events"] = 1
    elif change == "essential":
        report["essential_redaction"] = ["request.body.address"]
    elif change == "ambiguous":
        events[-1]["op"] = "report"
        events[-1]["fp"] = compute_fp("exception", "report", events[-1]["args"])
    elif change == "unknown":
        for frame in failure["frames"]:
            for k in ("app", "offset", "code_sha256"):
                frame.pop(k, None)
    elif change == "post":
        manifest["requests"].append("r-777")
        report["timings"].append(dict(report["timings"][0], req="r-777", phase="post"))
        report["post"].update(retained=1, observed_records=1, observed_requests=1)
        for key in ("observed", "retained"):
            report[key]["requests"] += 1
        for event in events[:2]:
            events.append(dict(event, req="r-777", seq=len(events), phase="post"))
        events[-1].update(op="future", fp=compute_fp("clock", "future", {}))
    elif change == "nested":
        manifest["nested"] = json.loads("["*40 + "0" + "]"*40)
    elif change == "extra":
        members["extra.json"] = b"{}"
    elif change == "missing":
        del members["failure.json"]
    elif change == "malformed_error":
        events[1].update(result=None, error={"type": "os.system", "msg": None})
    elif change == "fields":
        events[1]["result"]["value"] = False
    raw = b"".join(json.dumps(e).encode()+b"\n" for e in events)
    members["events.jsonl"] = raw
    manifest["events_sha256"] = "0"*64 if change == "hash" else hashlib.sha256(raw).hexdigest()
    members["manifest.json"] = json.dumps(manifest).encode()
    members["capture-report.json"] = json.dumps(report).encode()
    if change != "missing":
        members["failure.json"] = json.dumps(failure).encode()
    if change in ("duplicate", "NaN", "Infinity", "1e400"):
        extra = b'"schema_version":"1.0"' if change == "duplicate" else b'"bad":'+change.encode()
        members["manifest.json"] = b"{" + extra + b"," + members["manifest.json"][1:]
    with tarfile.open(path, "w:gz", format=tarfile.USTAR_FORMAT) as tar:
        for name, data in members.items():
            member = tarfile.TarInfo(f"{root}/{name}")
            if name == "manifest.json":
                if change == "traversal":
                    member.name = "../manifest.json"
                if change == "link":
                    member.type = tarfile.SYMTYPE
                    member.linkname = "events.jsonl"
                if change == "duplicate_member":
                    member.name = f"{root}/events.jsonl"
            member.size = len(data)
            tar.addfile(member, io.BytesIO(data))


@pytest.mark.parametrize("change", [
    "schema", "reference", "order", "ordinal", "fingerprint", "boolean", "shape", "path",
    "partial", "essential", "ambiguous", "nested", "extra", "missing", "malformed_error",
    "fields", "hash", "duplicate", "NaN", "Infinity", "1e400", "trimmed", "login",
    "contradiction", "traversal", "link", "duplicate_member",
])
async def test_reject_before_factory(archive, change):
    path, _, _ = archive
    mutate(path, change)
    report = await replay(path, app_factory=lambda: pytest.fail("factory ran"))
    assert report.verdict == "Incomplete" and report.reason and not report.execution_started
    if change == "hash":
        assert report.code == "CHECKSUM_MISMATCH"
    if change == "partial":
        assert report.coverage["repro_inputs_complete"]


@pytest.mark.parametrize("limit", ["MAX_COMPRESSED", "MAX_EXPANDED", "MAX_METADATA",
                                   "MAX_MEMBER", "MAX_EVENTS", "MAX_LINE", "MAX_DEPTH"])
async def test_limits(archive, limit, monkeypatch):
    path, _, app = archive
    monkeypatch.setattr("speedthinking.package." + limit, 1)
    report = await replay(path, app=app)
    assert report.verdict == "Incomplete" and not report.execution_started


@pytest.mark.parametrize("action", ["skip", "reorder", "extra", "ok", "different", "swallow", "socket"])
async def test_strictness(archive, action):
    path, handler, app = archive
    handler.action = action
    report = await replay(path, app=app)
    assert report.verdict == "Diverged" and report.reason
    if action == "different":
        assert report.signature_expected == report.signature_observed
        assert "instruction" in report.reason and report.unconsumed_events == 0
    if action == "swallow":
        assert report.divergences[0].actual.startswith("cache:get:")
        assert report.consumed_events == 0
    if action == "socket":
        assert report.connect_attempts == 1 and report.consumed_events == 0


@pytest.mark.parametrize("action,status,expected", [("status", 503, "Matched"), ("report", 200, "Incomplete"),
                                                   ("associated", None, "Matched")])
async def test_failure_precedence(live, tmp_path, action, status, expected):
    handler = Handler()
    handler.action = action
    app = STMiddleware(handler)
    await send_request(app, status)
    await live.idle.wait()
    path, = tmp_path.glob("*.tar.gz")
    assert (await replay(path, app=app)).verdict == expected
    if action == "status":
        handler.action = "wrong_status"
        assert (await replay(path, app=app)).verdict == "Diverged"


@pytest.mark.parametrize("change", ["unknown", "post"])
async def test_legacy_and_skipped_operations(archive, change):
    path, _, app = archive
    mutate(path, change)
    report = await replay(path, app=app)
    assert report.verdict == "Matched"
    if change == "unknown":
        assert not report.location_verified
    else:
        assert report.coverage["unsupported_skipped"] == 1
        assert report.coverage["skipped_post"] == ["r-777"]


async def test_cancel_restore_and_record_again(archive, live, monkeypatch):
    path, handler, app = archive
    original = (_state.config, _state._http_client, get_sink(), socket.socket.connect, sqlite3.connect)
    with monkeypatch.context() as m:
        def forbidden(*args, **kwargs):
            pytest.fail("replay touched live recording")
        m.setattr(RequestSession, "__init__", forbidden)
        m.setattr(RequestSession, "try_stage", forbidden)
        m.setattr(live, "emit", forbidden)
        handler.action = "cancel"
        handler.entered = asyncio.Event()
        task = asyncio.create_task(replay(path, app=app))
        await asyncio.wait_for(handler.entered.wait(), 3)
        with pytest.raises(RuntimeError, match="overlapping"):
            await replay(path, app=app)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert original == (_state.config, _state._http_client, get_sink(), socket.socket.connect, sqlite3.connect)
        handler.action = "normal"
        assert (await replay(path, app_factory=lambda: app)).verdict == "Matched"
    assert scope_var.get() is None and not _state._http_client.is_closed and not live.closed
    await send_request(app)
    await live.idle.wait()
    assert live.stats["published"] == 2


@pytest.mark.parametrize("source", ["network", "db", "deps"])
async def test_factory_guard(archive, source):
    path, _, app = archive

    def factory():
        try:
            if source == "network":
                with socket.socket() as sock:
                    sock.connect(("127.0.0.1", 1))
            elif source == "db":
                sqlite3.connect(":memory:")
            else:
                deps.clock.now()
        except BaseException:
            pass
        return app

    report = await replay(path, app_factory=factory)
    assert report.verdict == "Diverged" and not report.execution_started
    assert report.db_attempts == int(source == "db")
    assert report.connect_attempts == int(source == "network")
    with pytest.raises(ValueError):
        await replay(path)
    with pytest.raises(ValueError):
        await replay(path, app=app, app_factory=factory)


async def test_new_essential_policy_rejects_mask_collisions(live, tmp_path, monkeypatch):
    from dataclasses import replace
    handler = STMiddleware(Handler())
    assert mask_shape("North") == mask_shape("South")
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=handler), base_url="http://shop") as c:
        with pytest.raises(TypeError):
            await c.post("/orders/checkout", json={"address": "North"})
    await live.idle.wait()
    path, = tmp_path.glob("*.tar.gz")
    cfg = replace(_state.config, essential_fields=(("POST", "/orders/checkout", "request.body", "address", False),))
    monkeypatch.setattr(_state, "config", cfg)
    report = await replay(path, app=handler)
    assert not report.execution_started and report.code == "UNSUPPORTED_TRANSFORMATION"


async def test_cleanup_does_not_replace_mismatch(archive, monkeypatch):
    path, handler, app = archive
    handler.action = "reorder"

    async def broken(self):
        raise RuntimeError("sensitive detail")

    monkeypatch.setattr(ReplayTransport, "aclose", broken)
    report = await replay(path, app=app)
    assert report.verdict == "Diverged" and report.reason == "boundary call mismatch"
    assert report.divergences[0].actual.startswith("rand:hex:")
    assert "sensitive detail" not in report.model_dump_json()
    assert scope_var.get() is None
