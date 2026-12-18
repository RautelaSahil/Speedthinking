import asyncio
import threading

import pytest
import httpx

from speedthinking import STMiddleware, aclose, configure, startup
from speedthinking.runtime import get_sink

from speedthinking.config import STConfig
from speedthinking.controller import IncidentController
from speedthinking.events import FailureInfo, RequestRecord


class Writer:
    def __init__(self):
        self.jobs = []
        self.gate = threading.Event()
        self.gate.set()
        self.fail = False

    def write(self, job):
        assert self.gate.wait(5)
        if self.fail:
            raise OSError
        self.jobs.append(job)
        return 123


def emit(controller, number, signature=None):
    req = str(number)
    r = RequestRecord(req=req, started_ns=1, ended_ns=2)
    failure = FailureInfo(signature=signature, req=req, exc_type="Error") if signature else None
    controller.emit(r, failure)


async def test_deadline_loss_and_suppressed_history():
    now = 0
    writer = Writer()
    c = IncidentController(STConfig(), writer, lambda: now)
    c.admission(False, True)
    c.admission(False, False)
    now = 31
    emit(c, 1, "A")
    stale = c.window
    now = 45
    emit(c, 2, "A")
    now = 46
    emit(c, 3, "A")
    c._timeout(stale)
    await asyncio.wait_for(c.idle.wait(), 2)
    first, = writer.jobs
    assert not first.pre_loss
    assert [e.record.req for e in first.post] == ["2"]
    assert c.stats["suppressed"] == 1
    emit(c, 4, "A")
    c.admission(False, True)
    emit(c, 5, "B")
    c.admission(False, False)
    await c.aclose()
    second = writer.jobs[1]
    assert [e.record.req for e in second.pre] == ["1", "2", "3", "4"]
    assert second.pre_loss == {"admission": 1}
    assert second.reason == "shutdown"
    assert not c.budget.refs and not c.pending


@pytest.mark.parametrize("limit,expected,reason", [(25600, 50, "post_count"),
                                                    (1024, 2, "post_bytes"), (900, 1, "post_bytes")])
async def test_post_limits(limit, expected, reason):
    writer = Writer()
    c = IncidentController(STConfig(post_bytes=limit), writer)
    emit(c, 0, "A")
    for i in range(1, 51):
        emit(c, i)
    await c.aclose()
    job, = writer.jobs
    assert len(job.post) == expected and job.reason == reason
    assert bool(job.post_loss) == (limit == 900)
    assert not c.budget.refs


async def test_blocked_worker_pending_signatures_and_timeout():
    writer = Writer()
    writer.gate.clear()
    c = IncidentController(STConfig(post_window_s=0, shutdown_timeout_s=0.01), writer)
    try:
        emit(c, 1, "A")
        emit(c, 2, "B")
        emit(c, 3, "C")
        for i in range(1100):
            c._cool(str(i), True)
        emit(c, 4, "A")
        assert c.pending == {"A", "B"}
        assert c.stats["queue_full"] == c.stats["suppressed"] == 1
        await c.aclose()
        assert c.stats["unfinished_at_timeout"] == c.stats["abandoned"] == 1
        assert c.pending == {"A"} and len(c.budget.refs) == 1
    finally:
        writer.gate.set()
        await asyncio.wait_for(c.idle.wait(), 2)
    assert not c.budget.refs and not c.pending


async def test_failed_publication_retries_and_budget_releases():
    writer = Writer()
    now = 0
    c = IncidentController(STConfig(post_window_s=0), writer, lambda: now)
    writer.fail = True
    emit(c, 1, "A")
    await asyncio.wait_for(c.idle.wait(), 2)
    writer.fail = False
    emit(c, 2, "A")
    now = 2
    emit(c, 3, "A")
    await c.aclose()
    assert c.stats["write_errors"] == c.stats["published"] == c.stats["suppressed"] == 1
    assert not c.budget.refs
    tiny = IncidentController(STConfig(retention_bytes=(8 << 20)+600), writer)
    emit(tiny, 1)
    emit(tiny, 2, "B")
    await tiny.aclose()
    assert tiny.stats["retention_rejections"] == 1
    assert tiny.budget.peak <= tiny.cfg.retention_bytes and not tiny.budget.refs


async def test_middleware_admission_loss_and_5xx(tmp_path):
    configure(config=STConfig(mode="record", max_inflight_recorded=1, post_window_s=0,
                              spool_dir=str(tmp_path), app_version="test"))
    startup()
    controller = get_sink()
    writer = Writer()
    controller.writer = writer
    entered, resume = asyncio.Event(), asyncio.Event()

    async def app(scope, receive, send):
        if scope["path"] == "/":
            entered.set()
            await resume.wait()
        await send({"type": "http.response.start", "status": 503, "headers": []})
        await send({"type": "http.response.body", "body": b"{}"})

    try:
        transport = httpx.ASGITransport(app=STMiddleware(app))
        async with httpx.AsyncClient(transport=transport, base_url="http://shop") as client:
            first = asyncio.create_task(client.get("/"))
            await asyncio.wait_for(entered.wait(), 2)
            assert (await client.get("/orders/checkout")).status_code == 503
            resume.set()
            assert (await first).status_code == 503
    finally:
        resume.set()
        await aclose()
        configure(config=STConfig())
    job, = writer.jobs
    assert job.pre_loss == {"admission": 1}
    assert job.trigger.failure.exc_type == "HTTP5xx"
    assert not controller.budget.refs
