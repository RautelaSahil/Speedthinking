"""Offline, trigger-only replay. The process-wide guard is not a sandbox."""
from __future__ import annotations

import asyncio
import socket
import sqlite3
import threading
from contextlib import contextmanager
from typing import Any, Literal

import httpx
from pydantic import BaseModel, Field

from .adapters.http import ReplayTransport
from .events import FailureInfo, RequestRecord, compute_http5xx_signature, compute_signature
from .matching import (Divergence, DivergenceError, ReplayCursor, ReplayScope,
                       UnsupportedRecording, scope_var)
from .package import InvalidPackage, load_package, validate_trigger

Verdict = Literal["Matched", "Resolved", "Diverged", "Incomplete"]
_guard_lock = threading.Lock()


class IsolationViolation(RuntimeError):
    pass


class ReplayReport(BaseModel):
    verdict: Verdict
    signature_expected: str = ""
    signature_observed: str | None = None
    divergences: list[Divergence] = Field(default_factory=list)
    consumed_events: int = 0
    unconsumed_events: int = 0
    connect_attempts: int = 0
    db_attempts: int = 0
    execution_started: bool = False
    reason: str | None = None
    code: str | None = None
    location_verified: bool = False
    observed_line: int | None = None
    expected_line: int | None = None
    scope: Literal["trigger"] = "trigger"
    coverage: dict = Field(default_factory=dict)
    isolation: str = "socket-guard (not a security boundary)"


@contextmanager
def socket_guard():
    """Guard the common Python connection entry points only during offline replay."""
    if not _guard_lock.acquire(blocking=False):
        raise RuntimeError("overlapping replay guards are unsupported")
    stats = {"connect_attempts": 0, "db_attempts": 0}
    connect, connect_ex, db = socket.socket.connect, socket.socket.connect_ex, sqlite3.connect

    def block(key, reason):
        stats[key] += 1
        if scope := scope_var.get():
            try:
                scope.cursor.fail(reason)
            except DivergenceError:
                pass
        raise IsolationViolation(reason)

    def guarded_connect(*args, **kwargs):
        block("connect_attempts", "network connection attempted")

    def guarded_db(*args, **kwargs):
        block("db_attempts", "SQLite connection attempted")

    try:
        socket.socket.connect = socket.socket.connect_ex = guarded_connect
        sqlite3.connect = guarded_db
        yield stats
    finally:
        socket.socket.connect, socket.socket.connect_ex = connect, connect_ex
        sqlite3.connect = db
        _guard_lock.release()


def _compare_frames(expected, actual, report):
    # Older archives contain only basenames and no reliable app frame markers.
    left = [f for f in expected if f.get("app") is True]
    right = [f for f in actual if f.get("app") is True]
    if expected:
        report.expected_line = (left or expected)[-1]["lineno"]
    if right:
        report.observed_line = right[-1]["lineno"]
    if not left:
        return None
    if [(f["file"], f["func"]) for f in left] != [(f["file"], f["func"]) for f in right]:
        return "application frame stack changed"
    old, new = left[-1], right[-1]
    if old.get("code_sha256") and old["code_sha256"] == new.get("code_sha256"):
        if old.get("offset") != new["offset"] or old["lineno"] != new["lineno"]:
            return "different failing instruction in identical application code"
        report.location_verified = True
    return None


async def _drive(app, request, failure, report):
    args = request.args
    headers = {k: v for k, v in args["headers"].items() if k != "content-length"}
    if args["had_auth"]:
        headers["authorization"] = "Bearer st-replay-token"
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=True)
    async with httpx.AsyncClient(transport=transport, base_url="http://replay.local",
                                 trust_env=False) as client:
        report.execution_started = True
        try:
            response = await client.request(args["method"], args["path"], headers=headers, json=args["body"])
        except (IsolationViolation, UnsupportedRecording):
            raise
        except Exception as exc:
            report.signature_observed, frames = compute_signature(exc)
            if type(exc).__name__ != failure.exc_type or failure.exc_type == "HTTP5xx":
                return "unexpected application exception"
            if report.signature_observed != failure.signature:
                return "application failure signature changed"
            return _compare_frames(failure.frames, frames, report)
        if failure.exc_type != "HTTP5xx" or not 500 <= response.status_code < 600:
            return "expected failure absent"
        report.signature_observed = compute_http5xx_signature(args["path"], response.status_code)
        if report.signature_observed != failure.signature or response.status_code != failure.status_code:
            return "HTTP failure status changed"
        return None


def _incomplete(exc, signature=""):
    return ReplayReport(verdict="Incomplete", signature_expected=signature, code=exc.code,
                        reason=str(exc), coverage=exc.coverage)


class Replayer:
    def __init__(self, app: Any = None, *, app_factory=None):
        if (app is None) == (app_factory is None):
            raise ValueError("supply exactly one of app or app_factory")
        self.app = app
        self.app_factory = app_factory

    async def replay(self, record: RequestRecord, failure: FailureInfo) -> ReplayReport:
        try:
            request = validate_trigger(record, failure)
        except InvalidPackage as exc:
            return _incomplete(exc, failure.signature)
        cursor = ReplayCursor(record.req, record.events)
        report = ReplayReport(verdict="Diverged", signature_expected=failure.signature)
        reason = "application initialization failed"
        with socket_guard() as stats:
            http = httpx.AsyncClient(transport=ReplayTransport(), trust_env=False)
            scope = ReplayScope(cursor, http)
            token = scope_var.set(scope)
            try:
                app = self.app_factory() if self.app_factory is not None else self.app
                requests_to_replay = [(request, cursor)]
                for envelope, current in requests_to_replay:
                    if current.divergences:
                        break
                    scope.cursor = current
                    scope.executing = True
                    reason = await _drive(app, envelope, failure, report)
                    scope.executing = False
                    if current.divergences or current.remaining or reason:
                        break
            except (DivergenceError, IsolationViolation):
                reason = "boundary or isolation violation"
            except UnsupportedRecording:
                cursor.unsupported = "unsupported recorded operation"
            except Exception:
                reason = "replay execution failed" if report.execution_started else reason
            finally:
                scope.executing = False
                try:
                    await http.aclose()
                except (Exception, DivergenceError):
                    reason = "replay client cleanup failed"
                finally:
                    scope_var.reset(token)

        report.consumed_events = cursor.consumed
        report.unconsumed_events = cursor.remaining
        report.connect_attempts = stats["connect_attempts"]
        report.db_attempts = stats["db_attempts"]
        if cursor.divergences:
            report.divergences = cursor.divergences
            report.reason = cursor.divergences[0].reason
        elif any(stats.values()):
            report.reason = "real connection attempted"
        elif cursor.unsupported:
            report.verdict = "Incomplete"
            report.code = "UNSUPPORTED_TRIGGER_OPERATION"
            report.reason = cursor.unsupported
            return report
        elif cursor.remaining:
            report.reason = "recorded boundary events were not consumed"
        elif reason or not report.execution_started or report.signature_observed != failure.signature:
            report.reason = reason or "missing failure evidence"
        else:
            report.verdict = "Matched"
            return report
        report.code = "REPLAY_DIVERGENCE"
        if not report.divergences:
            report.divergences.append(Divergence(req=record.req, cursor=cursor.consumed, reason=report.reason))
        return report


async def replay(path, *, app=None, app_factory=None) -> ReplayReport:
    """Validate a local M2 archive and reproduce its trigger only."""
    runner = Replayer(app, app_factory=app_factory)
    try:
        package = await asyncio.to_thread(load_package, path)
    except InvalidPackage as exc:
        return _incomplete(exc)
    result = await runner.replay(package.trigger, package.failure)
    result.coverage = package.coverage
    return result
