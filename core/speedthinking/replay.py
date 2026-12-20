"""Offline trigger and interval replay. The process-wide guard is not a sandbox."""
from __future__ import annotations

import asyncio
import re
import socket
import sqlite3
import threading
from contextlib import contextmanager
from typing import Any, Literal

import httpx
from pydantic import BaseModel, Field

from .adapters.http import ReplayTransport
from .events import (FailureInfo, RequestRecord, canonical_json, compute_http5xx_signature,
                     compute_signature, response_class)
from .matching import (Divergence, DivergenceError, ReplayCursor, ReplayScope,
                       UnsupportedRecording, scope_var)
from .package import InvalidPackage, Step, load_package, validate_trigger
from .redact import HTTP_RESP_KEEP_FIELDS
from .verification import VerifyCursor, JobError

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
    scope: Literal["trigger", "interval"] = "trigger"
    trigger_matched: bool = False
    requests: list[dict] = Field(default_factory=list)
    executed: list[str] = Field(default_factory=list)
    unexecuted: list[str] = Field(default_factory=list)
    observed_status: int | None = None
    observed_exception: str | None = None
    comparison_coverage: str = "signature"
    coverage: dict = Field(default_factory=dict)
    isolation: str = "socket-guard (not a security boundary)"
    mode: Literal["repro", "verify"] = "repro"
    trace: list[dict] = Field(default_factory=list)
    unused: list[int] = Field(default_factory=list)
    truncated: bool = False
    checks: list[dict] = Field(default_factory=list)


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


def _compare_response(step, response, report):
    expected = step.response
    report.comparison_coverage = "status_only"
    if response.status_code != expected.args["status_code"]:
        return "response status changed"
    media = response_class(response.headers.get("content-type", ""), len(response.content))
    if step.record.response_class and media != step.record.response_class:
        return "response content class changed"
    if media != "json":
        return None
    kept = HTTP_RESP_KEEP_FIELDS
    if step.request.args["path"] == "/admin/inventory/adjust" and step.request.op == "POST":
        kept = kept | {"delta"}

    def project(body):
        return {k: v for k, v in body.items() if k in kept} if isinstance(body, dict) else {}

    old = project(expected.result["body"])
    new = project(response.json())
    if old or new:
        report.comparison_coverage = "kept_fields"
        if canonical_json(old) != canonical_json(new):
            return "policy-kept response fields changed"
    return None


async def _drive(app, step, report, verifier=None):
    request, failure = step.request, step.failure
    args = request.args
    headers = {k: v for k, v in args["headers"].items() if k != "content-length"}
    if args["had_auth"]:
        headers["authorization"] = "Bearer st-replay-token"
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=True)
    async with httpx.AsyncClient(transport=transport, base_url="http://replay.local",
                                 trust_env=False) as client:
        report.execution_started = True
        if failure is None:
            report.comparison_coverage = "not_compared"
        try:
            response = await client.request(args["method"], args["path"], headers=headers, json=args["body"])
        except (IsolationViolation, UnsupportedRecording):
            raise
        except Exception as exc:
            report.observed_exception = type(exc).__name__[:128]
            report.signature_observed, frames = compute_signature(exc)
            if verifier:
                _compare_frames(failure.frames, frames, report)
                return "unhandled exception during verification"
            if failure is None:
                return "unexpected application exception"
            if type(exc).__name__ != failure.exc_type or failure.exc_type == "HTTP5xx":
                return "unexpected application exception"
            if report.signature_observed != failure.signature:
                return "application failure signature changed"
            return _compare_frames(failure.frames, frames, report)
        report.observed_status = response.status_code
        if verifier:
            if failure.exc_type == "HTTP5xx" and response.status_code == failure.status_code:
                return "original HTTP failure recurred"
            verifier.response = response
            return None
        if failure is None:
            return _compare_response(step, response, report)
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
        return await self.run([Step(record, request, None, failure)], failure, "trigger", {})

    async def run(self, steps, failure, scope, coverage, check=None):
        report = ReplayReport(verdict="Matched", signature_expected=failure.signature,
                              scope=scope, coverage=coverage)
        if check is not None:
            report.mode = "verify"
            if scope != "trigger" or len(steps) != 1 or not callable(check):
                raise JobError("verification requires a trigger and assertion function")
        app = self.app
        with socket_guard() as stats:
            for step in steps:
                part, app = await self._step(step, app, stats, check)
                remaining = 2048 - len(report.trace)
                report.trace.extend(part.trace[:remaining])
                report.truncated |= part.truncated or len(part.trace) > remaining
                report.checks = part.checks
                report.unused = part.unused
                req = step.record.req
                if part.execution_started:
                    report.executed.append(req)
                report.requests.append(dict(
                    req=req, phase=step.record.phase, verdict=part.verdict, reason=part.reason,
                    expected_status=step.response.args["status_code"] if step.response else None,
                    observed_status=part.observed_status, observed_exception=part.observed_exception,
                    expected_exception=step.failure.exc_type if step.failure else None,
                    signature_expected=part.signature_expected, signature_observed=part.signature_observed,
                    consumed_events=part.consumed_events, unconsumed_events=part.unconsumed_events,
                    comparison_coverage=part.comparison_coverage))
                report.consumed_events += part.consumed_events
                report.unconsumed_events += part.unconsumed_events
                if req == failure.req:
                    report.trigger_matched = part.verdict == "Matched"
                    for attr in ("signature_observed", "expected_line", "observed_line", "location_verified",
                                 "observed_status", "observed_exception", "comparison_coverage"):
                        setattr(report, attr, getattr(part, attr))
                if part.verdict != "Matched":
                    report.verdict, report.reason, report.code = part.verdict, part.reason, part.code
                    report.divergences = part.divergences
                    break
        report.execution_started = bool(report.executed)
        report.unexecuted = [s.record.req for s in steps[len(report.executed):]]
        report.connect_attempts = stats["connect_attempts"]
        report.db_attempts = stats["db_attempts"]
        return report

    async def _step(self, step, app, stats, check=None):
        record, failure = step.record, step.failure
        verifier = VerifyCursor(step, check) if check is not None else None
        cursor = verifier or ReplayCursor(record.req, record.events)
        report = ReplayReport(verdict="Diverged", signature_expected=failure.signature if failure else "")
        reason = "application initialization failed"
        http = httpx.AsyncClient(transport=ReplayTransport(), trust_env=False)
        scope = ReplayScope(cursor, http)
        token = scope_var.set(scope)
        try:
            if app is None:
                app = self.app_factory()
            if not cursor.divergences:
                scope.executing = True
                reason = await _drive(app, step, report, verifier)
                if scope.in_transaction or (verifier and verifier.segment % 2):
                    cursor.fail("transaction left open")
        except (DivergenceError, IsolationViolation):
            reason = "boundary or isolation violation"
        except UnsupportedRecording:
            cursor.unsupported = "unsupported recorded operation"
        except Exception:
            reason = "replay execution failed" if report.execution_started else reason
        finally:
            scope.closed = True
            scope.executing = False
            try:
                await http.aclose()
            except (Exception, DivergenceError):
                reason = "replay client cleanup failed"
            finally:
                scope_var.reset(token)

        calls = verifier.calls if verifier else [(e.kind, e.op, e.seq) for e in cursor.matched]
        report.trace = [dict(req=record.req, kind=k, op=o, seq=i) for k, o, i in calls[:2048]]
        report.truncated = len(calls) > 2048
        if verifier:
            unused = verifier.unused_indices()
            report.unused = unused[:2048]
            report.truncated |= len(unused) > 2048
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
            return report, app
        elif verifier:
            report.comparison_coverage = "assertions"
            if reason or verifier.response is None:
                report.reason = reason or "missing verification response"
                report.code = "APPLICATION_FAILURE"
            else:
                failures = verifier.evaluate()
                # Only names declared by trusted code may leave the worker.
                # Failure strings can contain private input or response data.
                names = getattr(check, "check_names", ())
                if names:
                    if (type(names) is not tuple or len(names) > 64 or len(set(names)) != len(names)
                            or any(not re.fullmatch("[a-z][a-z0-9_]{0,47}", n) for n in names)
                            or not set(failures).issubset(names)):
                        raise JobError("invalid assertion identifiers")
                    report.checks = [{"name": n, "passed": n not in failures} for n in names]
                else:
                    report.checks = [{"name": "business_assertions", "passed": not failures,
                                      "failure_count": len(failures)}]
                if any(stats.values()):
                    raise JobError("assertion attempted real IO")
                if failures:
                    report.reason = "business assertions failed"
                    report.code = "ASSERTION_FAILED"
                else:
                    report.verdict = "Resolved"
            return report, app
        elif cursor.remaining:
            report.reason = "recorded boundary events were not consumed"
        elif reason or not report.execution_started or (failure and report.signature_observed != failure.signature):
            report.reason = reason or "missing failure evidence"
        else:
            report.verdict = "Matched"
            return report, app
        report.code = "BOUNDARY_MISMATCH" if verifier else "REPLAY_DIVERGENCE"
        if not report.divergences:
            report.divergences.append(Divergence(req=record.req, cursor=cursor.consumed, reason=report.reason))
        return report, app


async def replay(path, *, app=None, app_factory=None, scope="trigger") -> ReplayReport:
    """Validate a local M2 archive and reproduce its trigger or the full interval."""
    runner = Replayer(app, app_factory=app_factory)
    try:
        package = await asyncio.to_thread(load_package, path, scope=scope)
    except InvalidPackage as exc:
        report = _incomplete(exc)
        report.scope = scope
        report.unexecuted = report.coverage.get("selected", [])
        return report
    return await runner.run(package.steps, package.failure, scope, package.coverage)


async def verify(path, *, check, app=None, app_factory=None) -> ReplayReport:
    """Verify a trigger against a trusted, local business assertion."""
    if not callable(check):
        raise JobError("missing assertion function")
    runner = Replayer(app, app_factory=app_factory)
    try:
        package = await asyncio.to_thread(load_package, path)
        return await runner.run(package.steps, package.failure, "trigger", package.coverage, check)
    except InvalidPackage as exc:
        report = _incomplete(exc)
        report.mode = "verify"
        return report
