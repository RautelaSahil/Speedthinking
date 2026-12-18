"""M1 privacy checks at staging, sink and replay boundaries."""
import asyncio
import json
import sqlite3
import subprocess
import sys
import tarfile
from pathlib import Path
from urllib.parse import quote

import httpx
import pytest

from speedthinking import STMiddleware, aclose, configure, deps, report_exception
from speedthinking import redact
from speedthinking.config import STConfig
from speedthinking.controller import IncidentController
from speedthinking.context import RequestSession, enter_session, exit_session
from speedthinking.replay import Replayer
from speedthinking.sinks import MemorySink

EMAIL = "CANARY_EMAIL+private@company.test"
TOKEN = "CANARY_TOKEN/+secret"
PASSWORD = "CANARY_PASSWORD"
CARD = "CANARY_CARD"
UID = 826710354


@pytest.fixture
async def sink():
    target = MemorySink()
    configure(config=STConfig(mode="record"), sink=target)
    try:
        yield target
    finally:
        await aclose()
        configure(config=STConfig(mode="off"))


async def body(receive):
    raw = bytearray()
    while True:
        msg = await receive()
        raw.extend(msg.get("body", b""))
        if not msg.get("more_body"):
            return json.loads(raw or b"{}")


async def respond(send, data):
    await send({"type": "http.response.start", "status": 200, "headers": []})
    await send({"type": "http.response.body", "body": json.dumps(data).encode()})


def client(app):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=STMiddleware(app)), base_url="http://app")


async def test_canaries_at_stage_and_sink(sink, tmp_path, monkeypatch, caplog):
    staged = []
    original = RequestSession.try_stage

    def watch(session, event, size):
        staged.append(event.model_dump_json())
        return original(session, event, size)

    monkeypatch.setattr(RequestSession, "try_stage", watch)
    monkeypatch.setattr(redact, "_PSEUDO_KEY", b"never-persist-key-material-123456")
    db = str(tmp_path / "privacy.db")
    with sqlite3.connect(db) as conn:
        conn.execute("create table users(id, email, name, role)")
        conn.execute("insert into users values(?,?,?,?)", (UID, EMAIL, PASSWORD, "customer"))

    def delivery(request):
        assert json.loads(request.content)["email"] == EMAIL
        return httpx.Response(200, json={"eta_days": None, "password": PASSWORD})

    configure(mode="record", db_path=db, http_transport=httpx.MockTransport(delivery))
    payload = {"email": EMAIL, "user_id": UID, "items": [{"CaRd_NuMbEr": CARD, "pAssWORD": PASSWORD}],
               "sku": {"nested": TOKEN}, "qty": 2}

    async def app(scope, receive, send):
        assert await body(receive) == payload
        rows = deps.db.query("SELECT id, email, name, role FROM users WHERE email = ?", (EMAIL,))
        assert rows[0]["name"] == PASSWORD
        deps.db.query("select ? as private", (TOKEN,))
        deps.cache.set("stock:" + PASSWORD, payload, 30)
        assert deps.cache.get("stock:" + PASSWORD) == payload
        assert not deps.auth.verify(TOKEN).valid
        await deps.http.post(f"https://u:{PASSWORD}@delivery.test/{quote(TOKEN, safe='')}?a={CARD}", json=payload)
        report_exception(ValueError(CARD))
        raise RuntimeError(TOKEN)

    async with client(app) as c:
        with pytest.raises(RuntimeError, match="CANARY_TOKEN"):
            await c.post("/orders/checkout", json=payload, headers={"Authorization": TOKEN, "X-Request-ID": PASSWORD})
    (record, failure), = sink.items()
    assert [e.kind for e in record.events] == [
        "request", "db", "db", "cache", "cache", "auth", "http_out", "exception", "exception"]
    assert len(staged) == len(record.events)
    assert record.incomplete and record.had_auth
    assert failure.msg_sanitized is None and record.associated_failures[0].msg_sanitized is None
    assert record.events[5].result["claims"] == {}
    assert record.events[2].incomplete and "params" not in record.events[2].args
    assert record.events[0].args["body"]["user_id"] == record.events[1].result["rows"][0]["id"]
    folder = tmp_path / "spool"
    controller = IncidentController(STConfig(spool_dir=str(folder), app_version="test", post_window_s=0))
    try:
        controller.emit(record, failure)
        snapshot, = controller.ring.snapshot(controller.clock())
        ring_json = snapshot.record.model_dump_json()
    finally:
        await controller.aclose()
    archive, = folder.glob("*.tar.gz")
    with tarfile.open(archive) as tar:
        members = {m.name.split("/")[-1]: tar.extractfile(m).read().decode() for m in tar}
    assert len(members["events.jsonl"].splitlines()) == len(staged)
    report = json.loads(members["capture-report.json"])
    assert not report["repro_inputs_complete"] and report["essential_redaction"]
    assert report["redactions"] == record.redactions
    output = "\n".join(staged + [ring_json, *members.values(), record.model_dump_json(),
                                 failure.model_dump_json(), caplog.text])
    for secret in (EMAIL, TOKEN, PASSWORD, CARD, str(UID), redact._PSEUDO_KEY.decode()):
        assert secret not in output and quote(secret, safe="") not in output


@pytest.mark.parametrize("quote_body, expected", [({"eta_days": None}, "Matched"), ({}, "Incomplete")])
async def test_null_vs_missing(sink, quote_body, expected):
    configure(mode="record", http_transport=httpx.MockTransport(lambda _: httpx.Response(200, json=quote_body)))

    async def app(scope, receive, send):
        await body(receive)
        response = await deps.http.post("https://delivery.test/quote", json={"qty": 1})
        int(response.json()["eta_days"])

    async with client(app) as c:
        with pytest.raises((TypeError, KeyError)):
            await c.post("/orders/checkout", json={})
    (rec, failure), = sink.items()
    assert [e.kind for e in rec.events] == ["request", "http_out", "exception"]
    assert rec.events[1].result["body"] == quote_body
    assert rec.essential_redaction == ([] if quote_body else ["http_out.quote.response.eta_days"])
    assert rec.events[1].incomplete == (not quote_body)
    assert (await Replayer(STMiddleware(app)).replay(rec, failure)).verdict == expected


async def test_scope_counts_and_missing_delta(sink):
    async def app(scope, receive, send):
        await body(receive)
        await asyncio.sleep(0)
        await respond(send, {})

    async with client(app) as c:
        await asyncio.gather(*(c.post("/admin/inventory/adjust", json=p) for p in
                               ({"delta": -5, "password": PASSWORD}, {"delta": True}, {})))
        await c.post("/orders/checkout", json={"delta": -5, "email": EMAIL})
        await c.post("/login", json={"password": PASSWORD})
    records = [r for r, _ in sink.items()]
    assert len(records) == 5
    valid, = [r for r in records[:3] if not r.incomplete]
    assert valid.events[0].args["body"]["delta"] == -5
    assert sum("request.body.delta" in r.essential_redaction for r in records) == 2
    assert records[3].events[0].args["body"]["delta"] != -5
    assert records[3].redactions["pseudo_email"] == 1
    assert "pseudo_email" not in valid.redactions
    assert PASSWORD not in records[4].model_dump_json()


def test_identity_and_unsupported_values():
    class Unsupported:
        def __str__(self):
            pytest.fail("unsafe conversion")
        __repr__ = __str__

    fake = "id_0123456789abcdef"
    assert redact.pseudo_id(fake) != fake
    assert redact.pseudo_id("42") != redact.pseudo_id("43")
    assert redact.redact_cache_value("stock:WINTER-BLANKET", Unsupported()) == (None, True)
    for value in ("A1bcé", "你好"):
        assert redact.mask_shape(redact.mask_shape(value)) == redact.mask_shape(value)
    assert redact.mask_digits(redact.mask_digits(-42)) == -99


@pytest.mark.parametrize("target", ["redact_cache_key", "redact_cache_value"])
async def test_sanitizer_failure_preserves_application(sink, monkeypatch, target):
    from speedthinking.adapters import cache

    def broken(*args):
        raise ValueError(TOKEN)

    monkeypatch.setattr(cache, target, broken)
    async def app(scope, receive, send):
        deps.cache.set("stock:WINTER-BLANKET", 4, 10)
        await respond(send, {"stock": deps.cache.get("stock:WINTER-BLANKET")})

    async with client(app) as c:
        assert (await c.get("/products/WINTER-BLANKET")).json() == {"stock": 4}
    (rec, _), = sink.items()
    assert rec.incomplete and rec.degraded and TOKEN not in rec.model_dump_json()


async def test_fresh_process_replay_and_mutation(sink, monkeypatch):
    monkeypatch.setattr(redact, "_PSEUDO_KEY", b"A" * 32)
    configure(mode="record", http_transport=httpx.MockTransport(lambda _: httpx.Response(200, json={"eta_days": None})))

    async with client(forward_identity) as c:
        with pytest.raises(TypeError):
            await c.post("/orders/checkout", json={"user_id": 42})
    (record, failure), = sink.items()
    assert not record.incomplete
    assert record.redactions["pseudo_id"] == 2
    assert record.events[1].args["body"]["user_id"] == redact.pseudo_id("42")
    # Run the same handler from this file so its failure signature is unchanged.
    script = """
import asyncio, json, sys
import test_privacy as test
from speedthinking.events import RequestRecord, FailureInfo
from speedthinking.replay import Replayer
from speedthinking import STMiddleware, redact
redact._PSEUDO_KEY = b'B' * 32
record, failure = json.load(sys.stdin)
async def run():
    app = STMiddleware(test.forward_identity)
    rec = RequestRecord.model_validate(record)
    fail = FailureInfo.model_validate(failure)
    for change in (False, True):
        test.change_identity = change
        result = await Replayer(app).replay(rec, fail)
        print(result.verdict, result.connect_attempts)
asyncio.run(run())
"""
    result = subprocess.run([sys.executable, "-c", script], cwd=Path(__file__).parent,
                            input=json.dumps([record.model_dump(), failure.model_dump()]),
                            text=True, capture_output=True, timeout=20, check=True)
    assert result.stdout.splitlines() == ["Matched 0", "Diverged 0"]


change_identity = False


async def forward_identity(scope, receive, send):
    data = await body(receive)
    uid = "different" if change_identity else data["user_id"]
    response = await deps.http.post("https://delivery.test/quote", json={"user_id": uid})
    int(response.json()["eta_days"])


def test_metadata_nested_sessions_and_limits():
    outer = RequestSession("outer")
    token = enter_session(outer)
    try:
        outer.route = ("POST", "/orders/checkout")
        redact.redact_data({"email": EMAIL, "users": [{"password": PASSWORD}, {"password": PASSWORD}]})
        assert outer.redactions == {"pseudo_email": 1, "drop": 2}
        assert outer.staging_bytes > 0 and not outer.incomplete
        inner = RequestSession("inner", max_staging_bytes=1)
        nested = enter_session(inner)
        try:
            redact.redact_data({"email": EMAIL})
            assert inner.incomplete and inner.budget_exhausted
            assert inner.staging_bytes <= 1 and not inner.redactions
        finally:
            exit_session(nested)
        assert outer.redactions["pseudo_email"] == 1 and not outer.essential_redaction
    finally:
        exit_session(token)


def test_domain_dependency_and_db_fields():
    cfg = STConfig(identity_uses=(("POST", "/orders/checkout", "request.body.email", "domain"),))
    session = RequestSession("domain", config=cfg)
    session.route = ("POST", "/orders/checkout")
    token = enter_session(session)
    try:
        assert redact.redact_data({"email": EMAIL})["email"].endswith("@example.test")
        assert session.incomplete and session.essential_redaction == ["request.body.email"]
        sql = "SELECT stock FROM products WHERE sku = ?"
        assert redact.redact_sql_rows(sql, [])[1] is False
        assert redact.redact_sql_rows(sql, [{"stock": 0}])[0]["rows"] == [{"stock": 0}]
        assert redact.redact_sql_rows(sql, [{}])[1]
        assert session.essential_redaction[-1] == "db.query.products.stock"
    finally:
        exit_session(token)


async def test_auth_identity_and_expired_claims(sink):
    from speedthinking.adapters.auth import JwtAuth
    key = "private-synthetic-key-never-in-events-123"
    issuer = JwtAuth(key)
    configure(mode="record", jwt_secret=key)

    async def app(scope, receive, send):
        await body(receive)
        assert deps.auth.verify(issuer.issue_token(sub="42")).valid
        assert deps.auth.verify(issuer.issue_token(sub=TOKEN, ttl_s=-1)).expired
        assert not deps.auth.verify(JwtAuth("x" * 32).issue_token(sub=PASSWORD)).valid
        await respond(send, {})

    async with client(app) as c:
        await c.post("/orders/checkout", json={"user_id": 42})
    (rec, _), = sink.items()
    assert [e.kind for e in rec.events] == ["request", "auth", "auth", "auth", "response"]
    uid = rec.events[0].args["body"]["user_id"]
    assert rec.events[1].result["claims"]["sub"] == uid == redact.pseudo_id("42")
    assert rec.events[2].result["claims"] == rec.events[3].result["claims"] == {}
    assert not rec.incomplete and rec.redactions["pseudo_id"] == 2
    assert all(secret not in rec.model_dump_json() for secret in (key, TOKEN, PASSWORD))


async def test_dependency_exception_and_dynamic_path(sink):
    calls = []
    failure = httpx.ReadTimeout(TOKEN)

    def delivery(request):
        calls.append(request)
        raise failure

    configure(mode="record", http_transport=httpx.MockTransport(delivery))

    async def app(scope, receive, send):
        await deps.http.post("https://delivery.test/quote", json={"qty": 1})

    async with client(app) as c:
        with pytest.raises(httpx.ReadTimeout) as caught:
            await c.get("/users/" + quote(EMAIL, safe=""))
    (rec, primary), = sink.items()
    assert len(calls) == 1 and caught.value is failure
    event, = [e for e in rec.events if e.kind == "http_out"]
    assert event.error["msg"] is None and not event.incomplete
    assert primary.msg_sanitized is None and rec.essential_redaction == ["request.path"]
    assert EMAIL not in rec.model_dump_json() and TOKEN not in rec.model_dump_json()

async def test_configured_essential_fields_cannot_override_privacy(sink):
    configure(config=STConfig(mode="record", essential_fields=(
        ("POST", "/orders/checkout", "request.body", "password", False),
        ("POST", "/orders/checkout", "request.body", "address", False),
        ("POST", "/orders/checkout", "request.body", "coupon", True),
        ("POST", "/orders/checkout", "request.body", "qty", False),
        ("POST", "/orders/checkout", "response.body", "stock", False),
    )))

    async def app(scope, receive, send):
        assert (await body(receive))["password"] == PASSWORD
        await respond(send, {"stock": 0})

    async with client(app) as c:
        await c.post("/orders/checkout", json={"password": PASSWORD, "address": "Snow Lane", "coupon": None})
    (rec, _), = sink.items()
    assert rec.incomplete and rec.events[0].incomplete and not rec.events[1].incomplete
    assert set(rec.essential_redaction) == {"request.body.password", "request.body.address", "request.body.qty"}
    assert rec.events[0].args["body"]["coupon"] is None
    assert PASSWORD not in rec.model_dump_json() and "Snow Lane" not in rec.model_dump_json()
    assert sink.total_bytes == rec.approx_bytes
    tiny = MemorySink(max_bytes=rec.approx_bytes - 1)
    tiny.emit(rec, None)
    assert tiny.total_bytes == 0 and not tiny.items()
