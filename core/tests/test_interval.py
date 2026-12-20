"""Interval contracts using recorded ASGI handlers and deterministic monotonic offsets."""
import asyncio
from contextvars import copy_context
import io
import json
import tarfile

import httpx
import pytest

from speedthinking import STMiddleware, aclose, configure, deps, startup
from speedthinking.config import STConfig
from speedthinking.matching import scope_var
from speedthinking.replay import replay
from speedthinking.ring import Entry, Job
from speedthinking.runtime import get_sink
from speedthinking.sinks import LocalSink, MemorySink


class Scenario:
    def __init__(self, change=None):
        self.calls = []
        self.change = change
        self.arrived = asyncio.Event()
        self.context = None
        self.clients = []

    async def __call__(self, scope, receive, send):
        raw = b""
        while True:
            msg = await receive()
            raw += msg.get("body", b"")
            if not msg.get("more_body"):
                break
        i = json.loads(raw)["qty"]
        self.calls.append(i)
        if scope_var.get():
            self.clients.append(deps.http)
            assert not deps.http.cookies and b"cookie" not in dict(scope["headers"])
            deps.http.cookies.set("private", "cookie")
            if i == 1:
                self.context = copy_context()
            if i == 2:
                with pytest.raises(RuntimeError, match="closed"):
                    await asyncio.to_thread(self.context.run, deps.clock.now)
        if self.change == ("cancel", i):
            self.arrived.set()
            await asyncio.Event().wait()
        if self.change == ("extra", i):
            deps.rand.random()
        if self.change != ("skip", i):
            await asyncio.to_thread(deps.clock.now)
        if self.change == ("crash", i):
            raise RuntimeError("private exception message")
        if i in (3, 4) and self.change != ("normal", i):
            if 1 not in self.calls:
                raise ValueError("missing history")
            raise LookupError("expected")
        status = 409 if i == 6 and self.change != ("status", i) else 200
        headers = [(b"content-type", b"application/json"), (b"set-cookie", b"secret=x")]
        if self.change == ("media", i):
            headers[0] = (b"content-type", b"text/plain")
        payload = {"stock": 0, "coupon": None}
        if self.change == ("body", i):
            payload["stock"] = False
        if self.change == ("missing", i):
            del payload["coupon"]
        await send({"type": "http.response.start", "status": status, "headers": headers})
        await send({"type": "http.response.body", "body": json.dumps(payload).encode()})


@pytest.fixture
async def archive(tmp_path):
    sink = MemorySink()
    cfg = STConfig(mode="record", spool_dir=str(tmp_path), app_version="test")
    configure(config=cfg, sink=sink)
    try:
        transport = httpx.ASGITransport(app=STMiddleware(Scenario()), raise_app_exceptions=False)
        async with httpx.AsyncClient(transport=transport, base_url="http://shop") as client:
            for i in range(1, 7):
                await client.post("/orders/checkout", json={"qty": i})
        entries = []
        for i, (r, failure) in enumerate(sink.items()):
            r.started_mono = float(i)
            entries.append(Entry.capture(r, failure, float(i+1)))
        job = Job(tuple(entries[:2]), entries[2], tuple(entries[3:]), 30, 15, "deadline", {}, {}, 0)
        LocalSink(cfg).write(job)
        path, = tmp_path.glob("*.tar.gz")
        yield path
    finally:
        await aclose()
        configure(config=STConfig())


def rewrite(path, change):
    with tarfile.open(path) as tar:
        members = [(m, tar.extractfile(m).read()) for m in tar]
    with tarfile.open(path, "w:gz", format=tarfile.USTAR_FORMAT) as tar:
        for member, data in members:
            if member.name.endswith("capture-report.json"):
                report = json.loads(data)
                rows = report["timings"]
                if change == "short_history":
                    report.update(faithful=False, interval_complete=False, actual_pre_s=12)
                elif change == "legacy":
                    for row in rows:
                        del row["outcome"]
                elif change == "overlap":
                    rows[-1]["start_s"] -= 0.01
                elif change == "wrong_retry":
                    rows[3]["outcome"]["signature"] = "a"*12
                elif change == "wall_clock":
                    rows[-1]["started_ns"] = 1
                data = json.dumps(report).encode()
                member.size = len(data)
            tar.addfile(member, io.BytesIO(data))


def test_short_history_keeps_recorded_requests_and_reports_gap(archive):
    from speedthinking.package import load_package
    rewrite(archive, "short_history")
    for scope, count in (("trigger", 1), ("interval", 6)):
        pkg = load_package(archive, scope=scope)
        assert len(pkg.steps) == count
        assert pkg.coverage["history_short"] and not pkg.coverage["faithful"]


@pytest.mark.parametrize("change", [("crash", 1), ("crash", 5), ("body", 1), ("missing", 1),
                                    ("extra", 2), ("skip", 3), ("normal", 4), ("skip", 5),
                                    ("media", 5), ("status", 6)])
async def test_stop_first(archive, change):
    app = Scenario(change)
    result = await replay(archive, scope="interval", app=STMiddleware(app))
    i = change[1]
    assert result.verdict == "Diverged" and result.trigger_matched == (i > 3)
    assert app.calls == list(range(1, i+1))
    assert result.unexecuted == [f"r-{n:03}" for n in range(i+1, 7)]
    assert result.divergences[0].req == f"r-{i:03}"
    assert all(c.is_closed for c in app.clients)
    if change[0] == "crash":
        assert result.requests[-1]["observed_exception"] == "RuntimeError"
        assert result.requests[-1]["signature_observed"]
        assert "private exception" not in result.model_dump_json()


@pytest.mark.parametrize("change,code", [("legacy", "MISSING_REQUEST_OUTCOMES"),
                                         ("overlap", "OVERLAPPING_REQUESTS"),
                                         ("wrong_retry", "INVALID_ARCHIVE")])
async def test_preflight(archive, change, code):
    rewrite(archive, change)
    app = Scenario()
    app.calls.append(1)
    assert (await replay(archive, app=app)).verdict == "Matched"
    result = await replay(archive, scope="interval", app_factory=lambda: pytest.fail("factory ran"))
    assert result.code == code and result.verdict == "Incomplete" and not result.execution_started
    assert len(result.unexecuted) == 6


async def test_equal_monotonic_endpoints_and_state(archive):
    rewrite(archive, "wall_clock")
    assert (await replay(archive, app=Scenario())).verdict == "Diverged"
    app = Scenario()
    result = await replay(archive, scope="interval", app_factory=lambda: STMiddleware(app))
    assert result.verdict == "Matched" and result.consumed_events == 6
    assert app.calls == list(range(1, 7))
    assert len(set(app.clients)) == 6 and all(c.is_closed for c in app.clients)
    assert app.context.get(scope_var).closed


async def test_cancel_post_restores_runtime(archive, tmp_path):
    configure(config=STConfig(mode="record", spool_dir=str(tmp_path)))
    startup()
    controller = get_sink()
    app = Scenario(("cancel", 5))
    task = asyncio.create_task(replay(archive, scope="interval", app=STMiddleware(app)))
    await asyncio.wait_for(app.arrived.wait(), 2)
    with pytest.raises(RuntimeError, match="overlapping"):
        await replay(archive, scope="interval", app=Scenario())
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert all(c.is_closed for c in app.clients) and scope_var.get() is None
    assert get_sink() is controller and not controller.closed and not controller.ring.items
    assert (await replay(archive, scope="interval", app=STMiddleware(Scenario()))).verdict == "Matched"
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=STMiddleware(Scenario())),
                                 base_url="http://shop") as client:
        assert (await client.post("/orders/checkout", json={"qty": 1})).status_code == 200
    assert len(controller.ring.items) == 1
