"""Comprehensive M0b core tests covering adapters, SQLite transactions, streaming, safety, and limits."""

from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path
from typing import Any

import httpx
import pytest

from speedthinking import STMiddleware, aclose, configure, deps, report_exception, startup
from speedthinking.adapters.cache import TTLCache
from speedthinking.adapters.db import SqliteDb, _db_slot_var
from speedthinking.config import STConfig
from speedthinking.context import RequestSession, enter_session, exit_session, get_session
from speedthinking.events import Event, FailureInfo, RequestRecord, canonical_json, compute_fp
from speedthinking.recorder import ReplayIsolationError
from speedthinking.replay import ReplayCursor, Replayer
from speedthinking.runtime import ReplayAdapterUnavailableError, _state, get_runtime_stats, issue_demo_token
from speedthinking.sinks import MemorySink


def _setup_test_db(tmp_path: Path) -> str:
    db_file = str(tmp_path / "test.db")
    db = SqliteDb(db_file)
    db.execute("CREATE TABLE IF NOT EXISTS products (sku TEXT PRIMARY KEY, stock INTEGER, price REAL, version INTEGER)")
    db.execute("DELETE FROM products")
    db.execute("INSERT INTO products (sku, stock, price, version) VALUES ('WINTER-BLANKET', 5, 100.0, 1)")
    return db_file


async def test_mutable_arguments_and_results_snapshots(tmp_path: Path) -> None:
    """Section 3: Mutable dependency arguments and results are snapshotted safely."""
    sink = MemorySink()
    cache = TTLCache()
    configure(
        config=STConfig(mode="record"),
        cache=cache,
        sink=sink,
    )

    async def app_fn(scope: dict[str, Any], receive: Any, send: Any) -> None:
        arg_payload = {"sku": "WINTER-BLANKET", "qty": 2}
        deps.cache.set("stock:WINTER-BLANKET", arg_payload, 60.0)
        arg_payload["qty"] = 999  # Mutate caller argument after call

        fetched = deps.cache.get("stock:WINTER-BLANKET")
        assert fetched is not None
        fetched["qty"] = 777  # Mutate returned object after call

        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"{}"})

    app = STMiddleware(app_fn, sink=sink)
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
            resp = await client.get("/test")
            assert resp.status_code == 200

        record, _ = sink.items()[0]
        set_ev = next(ev for ev in record.events if ev.kind == "cache" and ev.op == "set")
        get_ev = next(ev for ev in record.events if ev.kind == "cache" and ev.op == "get")
        assert set_ev.args["value"]["qty"] == 2
        assert get_ev.result is not None
        assert get_ev.result["value"]["qty"] == 2
    finally:
        await aclose()
        configure(mode="off")


async def test_failure_precedence_and_non_duplication() -> None:
    """Section 2.1 & 3: Terminal crash beats reported exception; HTTP5xx fires only when no exception."""
    sink = MemorySink()
    configure(config=STConfig(mode="record"), sink=sink)

    async def app_crash_after_report(scope: dict[str, Any], receive: Any, send: Any) -> None:
        path = scope["path"]
        if path == "/crash-after-report":
            report_exception(ValueError("handled first"))
            raise TypeError("terminal crash")
        if path == "/handled-500":
            exc = ValueError("handled error")
            report_exception(exc)
            report_exception(exc)  # Duplicate report of same object is ignored
            await send({"type": "http.response.start", "status": 500, "headers": []})
            await send({"type": "http.response.body", "body": b'{"error":"bad"}'})
            return
        await send({"type": "http.response.start", "status": 503, "headers": []})
        await send({"type": "http.response.body", "body": b"{}"})

    app = STMiddleware(app_crash_after_report, sink=sink)
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=True),
            base_url="http://t",
        ) as client:
            with pytest.raises(TypeError):
                await client.get("/crash-after-report")
            r2 = await client.get("/handled-500")
            assert r2.status_code == 500
            r3 = await client.get("/bare-503")
            assert r3.status_code == 503

        items = sink.items()
        assert len(items) == 3

        # 1. Terminal crash becomes primary; handled ValueError retained in associated_failures.
        rec1, fail1 = items[0]
        assert fail1 is not None and fail1.exc_type == "TypeError"
        assert len(rec1.associated_failures) == 1
        assert rec1.associated_failures[0].exc_type == "ValueError"
        assert [ev.seq for ev in rec1.events] == list(range(len(rec1.events)))

        # 2. Handled report_exception + 500 status does NOT duplicate with HTTP5xx.
        rec2, fail2 = items[1]
        assert fail2 is not None and fail2.exc_type == "ValueError"
        assert rec2.associated_failures == []

        # 3. Bare 503 with no exception triggers HTTP5xx.
        _, fail3 = items[2]
        assert fail3 is not None and fail3.exc_type == "HTTP5xx"
    finally:
        await aclose()
        configure(mode="off")


async def test_replay_with_missing_adapter_fails_closed(tmp_path: Path) -> None:
    """Section 1.1 & 3: Replay mode fails closed on unimplemented replay adapters without calling real deps."""
    db_file = _setup_test_db(tmp_path)
    sink = MemorySink()
    configure(config=STConfig(mode="record", public_paths=("/boom",)), db_path=db_file, sink=sink)

    async def app_using_db(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["path"] == "/boom":
            _ = deps.db.query("SELECT stock FROM products WHERE sku = ?", ("WINTER-BLANKET",))
            raise RuntimeError("boom")
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"{}"})

    app = STMiddleware(app_using_db, sink=sink)
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=True),
            base_url="http://t",
        ) as client:
            with pytest.raises(RuntimeError):
                await client.get("/boom")

        rec, fail = sink.items()[0]
        assert fail is not None

        report = await Replayer(app).replay(rec, fail)
        assert report.verdict == "Diverged"
        assert any("not implemented for replay" in d.reason for d in report.divergences)

        # Direct call to recording adapter in replay mode must also fail closed.
        configure(mode="replay", db_path=db_file)
        with pytest.raises(ReplayAdapterUnavailableError):
            deps.db.query("SELECT stock FROM products WHERE sku = ?", ("WINTER-BLANKET",))
        with pytest.raises(ReplayIsolationError):
            _state._rec_clock.now()
    finally:
        await aclose()
        configure(mode="off")


async def test_oversized_structured_event_and_memory_sink_limits() -> None:
    """Section 1.4 & 3: Oversized events stay valid JSON marked incomplete; MemorySink caps count & bytes."""
    sink = MemorySink(max_records=2, max_bytes=2000)
    cfg = STConfig(mode="record", max_body_bytes=64 * 1024, max_event_bytes=1024, staging_bytes=8192)
    configure(config=cfg, sink=sink)

    async def app_fn(scope: dict[str, Any], receive: Any, send: Any) -> None:
        huge = "A" * 5000
        deps.cache.set("stock:HUGE", huge, 10.0)
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b'{"ok":true}'})

    app = STMiddleware(app_fn, sink=sink)
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
            await client.get("/one")
            await client.get("/two")
            await client.get("/three")

        # Count limit = 2 enforced
        assert len(sink) == 2
        assert sink.evicted_count >= 1
        assert sink.total_bytes <= 2000

        rec = sink.items()[-1][0]
        assert rec.incomplete is True
        assert rec.truncated_events >= 1
        cache_ev = next(ev for ev in rec.events if ev.kind == "cache")
        assert cache_ev.incomplete is True
        assert cache_ev.args.get("_truncated") is True
        # Valid JSON round-trip guaranteed
        parsed = Event.model_validate_json(canonical_json(cache_ev.model_dump()))
        assert parsed.incomplete is True
    finally:
        await aclose()
        configure(mode="off")


def test_nested_request_contexts_restored() -> None:
    """Section 3: Nested request contexts restore the previous context cleanly."""
    assert get_session() is None
    outer = RequestSession("r-outer")
    inner = RequestSession("r-inner")

    t_outer = enter_session(outer)
    try:
        assert get_session() is outer
        t_inner = enter_session(inner)
        try:
            assert get_session() is inner
        finally:
            exit_session(t_inner)
        assert get_session() is outer
    finally:
        exit_session(t_outer)
    assert get_session() is None


async def test_repeated_runtime_init_and_shutdown_no_leaks() -> None:
    """Section 3: Repeated configure/startup/aclose cycles close all HTTP clients."""
    clients: list[httpx.AsyncClient] = []
    for _ in range(5):
        configure(mode="record")
        startup()
        clients.append(deps.http)
        await aclose()

    assert all(c.is_closed for c in clients)
    configure(mode="off")


async def test_unsupported_request_body_preserved_for_app() -> None:
    """Section 1.5 & 3: Binary/non-JSON request body reaches app untouched; event marks incomplete."""
    sink = MemorySink()
    configure(config=STConfig(mode="record"), sink=sink)
    received_raw: list[bytes] = []

    async def app_fn(scope: dict[str, Any], receive: Any, send: Any) -> None:
        chunks: list[bytes] = []
        while True:
            msg = await receive()
            chunks.append(msg.get("body", b""))
            if not msg.get("more_body", False):
                break
        received_raw.append(b"".join(chunks))
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})

    app = STMiddleware(app_fn, sink=sink)
    payload = b"\x80\x81\xffbinary-body"
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
            resp = await client.post("/raw", content=payload)
            assert resp.status_code == 200

        assert received_raw == [payload]
        rec = sink.items()[0][0]
        assert rec.incomplete is True
        req_ev = next(ev for ev in rec.events if ev.kind == "request")
        assert req_ev.args["body"] is None
        assert req_ev.args["body_unsupported"] is True
    finally:
        await aclose()
        configure(mode="off")


async def test_recording_disabled_skips_sanitization_and_fingerprinting(monkeypatch: pytest.MonkeyPatch) -> None:
    """Section 3: ST_MODE=off executes real deps with zero redaction or fingerprinting."""
    import speedthinking.recorder as recorder_mod
    import speedthinking.redact as redact_mod

    def _boom(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("Should not sanitize or fingerprint when ST_MODE=off")

    monkeypatch.setattr(recorder_mod, "compute_fp", _boom)
    monkeypatch.setattr(redact_mod, "redact_data", _boom)
    configure(mode="off")

    async def app_fn(scope: dict[str, Any], receive: Any, send: Any) -> None:
        _ = deps.clock.now()
        deps.cache.set("stock:A", 1, 5.0)
        assert deps.cache.get("stock:A") == 1
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"{}"})

    app = STMiddleware(app_fn)
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
            resp = await client.get("/off")
            assert resp.status_code == 200
    finally:
        await aclose()


async def test_staging_budget_exhausted_skips_capture_work() -> None:
    """Section 3: Once staging budget is exhausted, expensive capture work is skipped."""
    sink = MemorySink()
    configure(config=STConfig(mode="record", staging_bytes=200, max_event_bytes=512), sink=sink)
    calls_made = 0

    class ExplodingAfterExhaustCache(TTLCache):
        pass

    cache = ExplodingAfterExhaustCache()
    configure(config=STConfig(mode="record", staging_bytes=200, max_event_bytes=512), cache=cache, sink=sink)

    async def app_fn(scope: dict[str, Any], receive: Any, send: Any) -> None:
        nonlocal calls_made
        for i in range(10):
            deps.cache.set("stock:SKU", i, 10.0)
            calls_made += 1
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"{}"})

    app = STMiddleware(app_fn, sink=sink)
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
            resp = await client.get("/budget")
            assert resp.status_code == 200

        assert calls_made == 10
        assert cache.get("stock:SKU") == 9
        rec = sink.items()[0][0]
        assert rec.incomplete is True
        assert rec.dropped_events >= 1
    finally:
        await aclose()
        configure(mode="off")


async def test_sqlite_transactions_rollback_recorder_fault_and_isolation(tmp_path: Path) -> None:
    """Section 2.2: Commits, exception rollbacks, recorder failures, cleanup, and concurrency."""
    db_file = _setup_test_db(tmp_path)
    sink = MemorySink()
    configure(config=STConfig(mode="record"), db_path=db_file, sink=sink)

    async def app_fn(scope: dict[str, Any], receive: Any, send: Any) -> None:
        path = scope["path"]
        if path == "/commit":
            with deps.db.transaction():
                deps.db.execute("UPDATE products SET stock = stock - ? WHERE sku = ? AND stock >= ?", (1, "WINTER-BLANKET", 1))
        elif path == "/rollback":
            with deps.db.transaction():
                deps.db.execute("UPDATE products SET stock = stock - ? WHERE sku = ? AND stock >= ?", (2, "WINTER-BLANKET", 2))
                raise ValueError("app error triggers rollback")
        elif path == "/concurrent":
            def _work() -> None:
                with deps.db.transaction():
                    deps.db.execute("UPDATE products SET stock = stock - ? WHERE sku = ? AND stock >= ?", (1, "WINTER-BLANKET", 1))
                    time.sleep(0.02)

            await asyncio.to_thread(_work)
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"{}"})

    app = STMiddleware(app_fn, sink=sink)
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=True),
            base_url="http://t",
        ) as client:
            # 1. Commit succeeds
            await client.get("/commit")
            assert SqliteDb(db_file).query("SELECT stock FROM products WHERE sku = ?", ("WINTER-BLANKET",))[0]["stock"] == 4
            assert _db_slot_var.get() is None

            # 2. Exception rolls back
            with pytest.raises(ValueError):
                await client.get("/rollback")
            assert SqliteDb(db_file).query("SELECT stock FROM products WHERE sku = ?", ("WINTER-BLANKET",))[0]["stock"] == 4
            assert _db_slot_var.get() is None

            # 3. Concurrent requests keep isolated request-scoped connections & transactions
            await asyncio.gather(client.get("/concurrent"), client.get("/concurrent"))
            assert SqliteDb(db_file).query("SELECT stock FROM products WHERE sku = ?", ("WINTER-BLANKET",))[0]["stock"] == 2

        # 4. Recorder failure during transaction still commits real DB changes
        class FailingSink:
            def emit(self, record: RequestRecord, failure: FailureInfo | None) -> None:
                raise RuntimeError("sink exploded")

        bad_app = STMiddleware(app_fn, sink=FailingSink())
        before_errs = get_runtime_stats()["recorder_errors"]
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=bad_app), base_url="http://t") as client:
            r = await client.get("/commit")
            assert r.status_code == 200
        assert SqliteDb(db_file).query("SELECT stock FROM products WHERE sku = ?", ("WINTER-BLANKET",))[0]["stock"] == 1
        assert get_runtime_stats()["recorder_errors"] > before_errs
    finally:
        await aclose()
        configure(mode="off")


async def test_streaming_response_and_cancellation_handling() -> None:
    """Section 2.3: Streaming chunks forwarded transparently; CancelledError propagates cleanly."""
    sink = MemorySink()
    configure(config=STConfig(mode="record"), sink=sink)

    async def streaming_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["path"] == "/cancel":
            raise asyncio.CancelledError()
        await send({"type": "http.response.start", "status": 200, "headers": [(b"content-type", b"application/json")]})
        await send({"type": "http.response.body", "body": b'{"sku":', "more_body": True})
        await send({"type": "http.response.body", "body": b'"WINTER-BLANKET"}', "more_body": False})

    app = STMiddleware(streaming_app, sink=sink)
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
            r = await client.get("/stream")
            assert r.status_code == 200
            assert r.json() == {"sku": "WINTER-BLANKET"}

            with pytest.raises(asyncio.CancelledError):
                await client.get("/cancel")

        items = sink.items()
        assert items[0][0].status_code == 200
        resp_ev = next(ev for ev in items[0][0].events if ev.kind == "response")
        assert resp_ev.result["body"] == {"sku": "WINTER-BLANKET"}

        cancel_rec, cancel_fail = items[1]
        assert cancel_rec.cancelled is True
        assert cancel_fail is None
        assert cancel_rec.exc_type == "CancelledError"
    finally:
        await aclose()
        configure(mode="off")


async def test_m0b_privacy_and_replay_fp_compatibility(tmp_path: Path) -> None:
    """Section 1.2 & 1.5: /login excluded, unregistered SQL excluded, auth token hidden, ReplayCursor compatible."""
    db_file = _setup_test_db(tmp_path)
    sink = MemorySink()
    configure(config=STConfig(mode="record"), db_path=db_file, jwt_secret="super-secret-signing-key-32bytes", sink=sink)
    token = issue_demo_token(sub="u-cust-1", role="customer")

    async def app_fn(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["path"] == "/login":
            while True:
                m = await receive()
                if not m.get("more_body", False):
                    break
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": json.dumps({"access_token": token}).encode()})
            return

        _ = deps.auth.verify(token)
        _ = deps.clock.now()
        _ = deps.rand.hex(4)
        _ = deps.db.query("SELECT sku, version FROM products WHERE sku = ?", ("raw-secret-param",))  # Unregistered SQL!
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"{}"})

    app = STMiddleware(app_fn, sink=sink)
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
            await client.post("/login", json={"email": "alice@festival.example", "password": "winter-pass"})
            await client.get("/check", headers={"authorization": f"Bearer {token}"})

        login_rec = sink.items()[0][0]
        raw_login = canonical_json(login_rec.model_dump()).decode("utf-8")
        assert "winter-pass" not in raw_login
        assert token not in raw_login
        assert login_rec.incomplete is True

        check_rec = sink.items()[1][0]
        raw_check = canonical_json(check_rec.model_dump()).decode("utf-8")
        assert token not in raw_check
        assert "raw-secret-param" not in raw_check
        assert "version" not in raw_check
        assert check_rec.incomplete is True

        # ReplayCursor compatibility across all boundary event types + JSON round-trip.
        round_tripped = RequestRecord.model_validate_json(canonical_json(check_rec.model_dump()))
        cursor = ReplayCursor(round_tripped.req, round_tripped.events)
        auth_ev = cursor.consume("auth", "verify", compute_fp("auth", "verify", {"has_token": True}))
        assert auth_ev.result is not None and auth_ev.result["valid"] is True
        cursor.consume("clock", "now", compute_fp("clock", "now", {}))
        cursor.consume("rand", "hex", compute_fp("rand", "hex", {"nbytes": 4}))
        cursor.consume("db", "query", compute_fp("db", "query", {"sql": "<unregistered>", "params_excluded": True}))
        assert cursor.remaining == 0
    finally:
        await aclose()
        configure(mode="off")
