"""Run the actual recorder, HTTP multipart serializer, Lambda routes and reader without AWS."""
import asyncio
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from email import policy
from email.parser import BytesParser
import hashlib
import io
import json
import os
from pathlib import Path
import threading
import time

import httpx
import pytest

from backend.src import handler as api
from dashboard.api.main import create_app
from examples.festival_shop.integration import festival
from speedthinking.cloud import AwsStore, CloudError, select_store
from speedthinking.config import STConfig
from speedthinking.outbox import AwsSink
from speedthinking.package import InvalidPackage
from speedthinking.store import LocalStore
from test_m4_incident3 import capture

BASE = "https://abc123.execute-api.ap-south-1.amazonaws.com"
S3 = "https://test-bucket.s3.ap-south-1.amazonaws.com/"
KEY = "a" * 64


class Error(Exception):
    def __init__(self, code):
        self.response = {"Error": {"Code": code}}


class Bucket:
    def __init__(self):
        self.data, self.metadata = {}, {}
        self.conflicts = defaultdict(list)
        self.lock = threading.Lock()
        self.expire = 0
        self.gets = 0

    def generate_presigned_post(self, Bucket, Key, ExpiresIn, Conditions):
        assert ExpiresIn == 300 and Conditions == [["content-length-range", 1, 5242880]]
        return {"url": S3, "fields": {"key": Key, "policy": "PRIVATE_POLICY"}}

    def generate_presigned_url(self, operation, Params, ExpiresIn):
        assert operation == "get_object" and ExpiresIn == 300
        self.gets += 1
        return S3 + Params["Key"] + "?secret=PRIVATE_SIGNATURE"

    def get_object(self, Bucket, Key, Range):
        if Key not in self.data:
            raise Error("NoSuchKey")
        if not self.data[Key]:
            raise Error("InvalidRange")
        limit = int(Range.split("-")[1]) + 1
        return dict(Body=io.BytesIO(self.data[Key][:limit]))

    def head_object(self, Bucket, Key):
        if Key not in self.data:
            raise Error("403")
        return dict(Metadata=self.metadata[Key], ContentLength=len(self.data[Key]))

    def put_object(self, Bucket, Key, Body, Metadata, IfNoneMatch):
        assert IfNoneMatch == "*"
        with self.lock:
            failures = self.conflicts[Key.split("/")[0]]
            if failures:
                raise Error(failures.pop(0))
            if Key in self.data:
                raise Error("PreconditionFailed")
            self.data[Key], self.metadata[Key] = Body, Metadata

    def list_objects_v2(self, Bucket, Prefix, MaxKeys, StartAfter=""):
        keys = sorted(k for k in self.data if k.startswith(Prefix) and k > StartAfter)
        return dict(Contents=[dict(Key=k, ETag="stable") for k in keys[:MaxKeys]], IsTruncated=len(keys)>MaxKeys)

    def request(self, request):
        if request.url.host == "test-bucket.s3.ap-south-1.amazonaws.com":
            assert "x-api-key" not in request.headers
            if request.method == "POST":
                raw = b"Content-Type: " + request.headers["content-type"].encode() + b"\r\n\r\n" + request.read()
                parts = list(BytesParser(policy=policy.default).parsebytes(raw).iter_parts())
                assert [p.get_param("name", header="content-disposition") for p in parts] == ["key","policy","file"]
                self.data[parts[0].get_payload(decode=True).decode()] = parts[-1].get_payload(decode=True)
                return httpx.Response(204)
            if self.expire:
                self.expire -= 1
                return httpx.Response(403)
            return httpx.Response(200, content=self.data[request.url.path[1:]])
        assert str(request.url).startswith(BASE + "/incidents")
        path = request.url.path
        name = path.split("/")[2] if path.count("/") > 1 else ""
        event = dict(routeKey=request.method + " " + (path.replace(name,"{id}") if name else path),
                     pathParameters={"id":name}, headers=dict(request.headers),
                     queryStringParameters=dict(request.url.params), body=request.read().decode())
        result = api.handler(event, None)
        return httpx.Response(result["statusCode"], content=result["body"].encode())


@pytest.fixture
def bucket(monkeypatch):
    b = Bucket()
    monkeypatch.setenv("ST_API_URL", BASE)
    monkeypatch.setenv("ST_API_KEY", KEY)
    monkeypatch.setenv("BUCKET", "test-bucket")
    monkeypatch.setenv("API_KEY_SHA256", hashlib.sha256(KEY.encode()).hexdigest())
    monkeypatch.setenv("TICKET_SECRET", "b" * 64)
    monkeypatch.setattr(api, "client", lambda: b)
    api.listed.cache_clear()
    return b


def call(route, body=None, incident="ST-00000001", key=KEY, **query):
    result = api.handler(dict(routeKey=route, pathParameters={"id":incident}, headers={"x-api-key":key},
                              queryStringParameters=query, body=json.dumps(body)), None)
    return result["statusCode"], json.loads(result["body"])


def stage(bucket, data=b"test bytes", incident="ST-00000001", stamp="2026-12-20T09:00:00+00:00"):
    row = dict(incident=incident, digest=hashlib.sha256(data).hexdigest(), size=len(data),
               exception="TypeError", signature="c"*12, repeats=1, created=stamp, route="/orders/checkout")
    status, form = call("POST /incidents", row)
    assert status == 200
    bucket.data[form["fields"]["key"]] = data
    return form["ticket"]


COMPLETE = "POST /incidents/{id}/complete"


@pytest.mark.parametrize("key", ["", "wrong", "🔑"])
def test_authentication(bucket, key):
    assert call("GET /incidents", key=key)[0] == 401


def test_ticket_integrity(bucket, monkeypatch):
    ticket = stage(bucket)
    ticket["payload"]["row"]["size"] += 1
    assert call(COMPLETE, ticket)[0] == 403
    ticket = stage(bucket)
    assert call(COMPLETE, ticket, "ST-99999999")[0] == 400
    monkeypatch.setattr(api.time, "time", lambda: ticket["payload"]["exp"])
    assert call(COMPLETE, ticket)[0] == 403
    assert call("GET /incidents")[1]["items"] == []


@pytest.mark.parametrize("data,expected", [(b"", 400), (b"corrupt",400), (b"a"*(api.MAX+1),413)])
def test_range_and_hash(bucket, data, expected):
    ticket = stage(bucket)
    bucket.data[ticket["payload"]["key"]] = data
    assert call(COMPLETE, ticket)[0] == expected


def test_maximum_and_duplicate_race(bucket):
    ticket = stage(bucket, b"x"*api.MAX)
    for prefix in ("incidents", "published"):
        bucket.conflicts[prefix].append("ConditionalRequestConflict")
    with ThreadPoolExecutor(max_workers=3) as pool:
        assert list(pool.map(lambda _: call(COMPLETE, ticket)[0], range(3))) == [200]*3
    assert call(COMPLETE, stage(bucket))[0] == 409
    assert len(call("GET /incidents")[1]["items"]) == 1
    bucket.data[api.marker(ticket["payload"]["row"])] = b"wrong marker"
    assert call(COMPLETE, ticket)[0] == 409


def test_interrupted_commit_and_access_denied(bucket, monkeypatch):
    ticket = stage(bucket)
    bucket.conflicts["published"] = ["ConditionalRequestConflict"]*3
    assert call(COMPLETE, ticket)[0] == 503
    assert not call("GET /incidents")[1]["items"]
    assert call(COMPLETE, ticket)[0] == 200
    def denied(**kwargs):
        raise Error("403")
    monkeypatch.setattr(bucket, "head_object", denied)
    assert call(COMPLETE, ticket)[0] == 503


def test_cursor(bucket):
    for i, stamp in enumerate(("2026-12-20T14:30:00.000002+05:30", "2026-12-20T09:00:00.000001Z",
                               "2026-12-20T09:00:00.000002Z")):
        name = f"ST-{i:08x}"
        assert call(COMPLETE, stage(bucket, incident=name, stamp=stamp), name)[0] == 200
    cloud = AwsStore(".", transport=httpx.MockTransport(bucket.request))
    page = cloud.list_summaries(2)
    assert [x["incident"] for x in page["items"]] == ["ST-00000000","ST-00000002"]
    assert cloud.list_summaries(2, page["cursor"])["items"][0]["incident"] == "ST-00000001"
    assert call("GET /incidents", cursor="../bad")[0] == 400


async def test_end_to_end(tmp_path, bucket, monkeypatch):
    source = await capture(tmp_path)
    incident = source.name[:-7]
    store = AwsStore(tmp_path, transport=httpx.MockTransport(bucket.request))
    digest = store.publish(source, time.monotonic()+10)
    source.unlink()
    bucket.expire = 1
    package = store.inspect(incident, "interval")
    assert bucket.gets == 2 and len(package.steps) == 6
    assert store.list_ids() == [incident]
    app = create_app(store, tmp_path, festival())
    async with app.router.lifespan_context(app), httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:8100") as c:
        inbox = await c.get("/api/incidents")
        detail = await c.get("/api/incidents/"+incident)
        assert inbox.json()["source"] == detail.json()["storage"] == "Amazon S3"
        assert detail.json()["digest"] == digest
        assert all(s not in inbox.text+detail.text for s in (KEY, "PRIVATE_", "https://"))
        if os.getenv("ST_TEST_FINCH") == "1":
            result = await app.state.jobs.run(incident,"original",scope="interval")
            assert result.archive_sha256 == digest and result.report.verdict == "Matched"
            assert result.report.consumed_events == 33 and not result.report.connect_attempts and not result.report.db_attempts
    bucket.expire = 2
    with pytest.raises(CloudError, match="denied"):
        store.inspect(incident)
    key = api.archive(incident)
    bucket.data[key] = b"x"*len(bucket.data[key])
    with pytest.raises(InvalidPackage):
        store.inspect(incident)


def test_no_redirect_or_key_forwarding(bucket, tmp_path, monkeypatch):
    monkeypatch.setenv("ST_SINK","aws")
    assert isinstance(select_store(tmp_path, local=True), LocalStore)
    assert isinstance(select_store(tmp_path), AwsStore)
    cloud = AwsStore(tmp_path, transport=httpx.MockTransport(lambda r: httpx.Response(302, headers={"location":"https://other"})))
    with pytest.raises(CloudError):
        cloud.list_ids()
    with pytest.raises(CloudError):
        cloud._request("GET","https://other/",s3=True)
    monkeypatch.delenv("ST_API_KEY")
    with pytest.raises(CloudError, match="ST_API_KEY"):
        AwsStore(tmp_path).list_ids()


async def test_recover_only_outbox(tmp_path,bucket,monkeypatch):
    store = AwsStore(tmp_path, transport=httpx.MockTransport(bucket.request))
    source = await capture(tmp_path)
    cfg = STConfig(sink="aws", spool_dir=str(tmp_path))
    folder = tmp_path / ".aws-outbox" / hashlib.sha256(BASE.encode()).hexdigest()[:24]
    folder.mkdir(parents=True)
    staged = folder/source.name
    staged.write_bytes(source.read_bytes())
    real = store.publish
    attempts = []
    def fail(*args):
        attempts.append(1)
        raise CloudError("AWS unavailable", retry=True)
    monkeypatch.setattr(store,"publish",fail)
    monkeypatch.setattr("speedthinking.outbox.random.uniform", lambda *_: .001)
    for success in (False,True):
        if success:
            monkeypatch.setattr(store,"publish",real)
        writer = AwsSink(cfg,store)
        try:
            for _ in range(100):
                status = writer.snapshot()
                if status["published"] or status["failed"]:
                    break
                await asyncio.sleep(.03)
            assert status["published"] == int(success)
            assert status["failed"] == int(not success)
            assert staged.exists() != success
            assert len(attempts)==4 and source.exists()
        finally:
            writer.close()
            writer.thread.join(1)


async def test_recorder_publishes_in_background(tmp_path, bucket, monkeypatch):
    from delivery_mock.main import app as delivery
    from demo_app.main import app
    from demo_app.seed import seed_database
    from speedthinking import configure, startup, aclose
    from speedthinking.adapters.cache import TTLCache
    from speedthinking.runtime import get_sink, issue_demo_token

    monkeypatch.setenv("ST_SINK", "aws")
    monkeypatch.setenv("ST_MODE", "record")
    monkeypatch.setenv("ST_PRE_WINDOW_S", "0")
    monkeypatch.setenv("ST_POST_WINDOW_S", "0")
    monkeypatch.setenv("ST_SPOOL_DIR", str(tmp_path))
    remote = AwsStore(tmp_path, transport=httpx.MockTransport(bucket.request))
    monkeypatch.setattr("speedthinking.outbox.AwsStore", lambda root: remote)
    db = str(tmp_path / "shop.db")
    seed_database(db)
    service = httpx.ASGITransport(app=delivery)
    configure(config=STConfig.from_env(), db_path=db, cache=TTLCache(), http_transport=service,
              jwt_secret="synthetic-test-signing-secret-32-chars")
    startup()
    writer = get_sink().writer
    assert isinstance(writer, AwsSink)
    try:
        async with httpx.AsyncClient(transport=service, base_url="http://delivery") as quotes:
            await quotes.post("/_fault", json={"mode": "null_eta"})
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
                                             base_url="http://shop") as shop:
                    token = issue_demo_token(sub="customer")
                    res = await shop.post("/orders/checkout", headers={"authorization": "Bearer " + token},
                                          json={"sku": "WINTER-BLANKET", "qty": 2})
                    assert res.status_code == 500
            finally:
                await quotes.post("/_fault", json={"mode": "ok"})
        for _ in range(150):
            if writer.snapshot()["published"]:
                break
            await asyncio.sleep(.02)
        assert writer.snapshot()["published"] == 1
        name, = remote.list_ids()
        assert remote.inspect(name).failure.exc_type == "TypeError"
        assert not list(tmp_path.rglob("*.tar.gz"))
        assert all(KEY.encode() not in raw and token.encode() not in raw for raw in bucket.data.values())
    finally:
        await aclose()
        configure(config=STConfig())


def test_malformed_summary_and_stale_denial(bucket):
    assert call("POST /incidents", {"incident": "../other"})[0] == 400
    assert call("GET /incidents/{id}", incident="../other")[0] == 400
    assert call("GET /incidents/{id}")[0] == 503
    assert call("GET /incidents", limit="101")[0] == 400


def test_missing_config_has_explicit_status(bucket, monkeypatch, tmp_path):
    monkeypatch.delenv("ST_API_KEY")
    store = AwsStore(tmp_path)
    with pytest.raises(CloudError):
        store.list_summaries()
    assert "ST_API_KEY" in store.status and not bucket.data


def test_inaccessible_archive_is_not_a_healthy_empty_inbox(bucket, tmp_path):
    assert call(COMPLETE, stage(bucket))[0] == 200
    del bucket.data[api.archive("ST-00000001")]
    cloud = AwsStore(tmp_path, transport=httpx.MockTransport(bucket.request))
    page = cloud.list_summaries()
    assert not page["items"] and page["degraded"] and cloud.status == "Partial access"
