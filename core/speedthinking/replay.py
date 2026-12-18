"""Replay engine, strict boundary cursor, socket isolation guard, and verdict classifier."""

from __future__ import annotations

import socket
from contextlib import contextmanager
from typing import Any, Iterator, Literal

import httpx
from pydantic import BaseModel, Field

from speedthinking.adapters.http import reset_replay_cursor, set_replay_cursor
from speedthinking.events import BOUNDARY_KINDS, Event, FailureInfo, RequestRecord, compute_signature
from speedthinking.recorder import ReplayIsolationError
from speedthinking.runtime import ReplayAdapterUnavailableError, aclose, configure, get_mode

Verdict = Literal["Matched", "Resolved", "Diverged", "Incomplete"]


class IsolationViolation(RuntimeError):
    """Raised when application code attempts real network IO during replay."""


class DivergenceError(BaseException):
    """Raised immediately on replay boundary divergence (bypasses app except Exception)."""

    def __init__(self, divergence: Divergence) -> None:
        self.divergence = divergence
        super().__init__(divergence.reason)


class Divergence(BaseModel):
    """Description of a single replay divergence."""

    req: str
    cursor: int
    reason: str
    expected: str | None = None
    actual: str | None = None


class ReplayReport(BaseModel):
    """Structured outcome of replaying an incident."""

    verdict: Verdict
    signature_expected: str
    signature_observed: str | None = None
    divergences: list[Divergence] = Field(default_factory=list)
    consumed_events: int = 0
    unconsumed_events: int = 0
    connect_attempts: int = 0
    isolation: str = "socket-guard (not a security boundary)"


class ReplayCursor:
    """Strict per-request ordered cursor over recorded boundary events (repro mode)."""

    def __init__(self, req_id: str, events: list[Event]) -> None:
        self.req_id = req_id
        self._events = [ev for ev in events if ev.kind in BOUNDARY_KINDS]
        self._idx = 0
        self.divergences: list[Divergence] = []

    @property
    def consumed(self) -> int:
        return self._idx

    @property
    def remaining(self) -> int:
        return len(self._events) - self._idx

    def consume(self, kind: str, op: str, fp: str) -> Event:
        actual = f"{kind}:{op}:{fp}"
        if self._idx >= len(self._events):
            div = Divergence(
                req=self.req_id,
                cursor=self._idx,
                reason="unexpected boundary call; recorded events exhausted",
                expected=None,
                actual=actual,
            )
            self.divergences.append(div)
            raise DivergenceError(div)

        ev = self._events[self._idx]
        expected = f"{ev.kind}:{ev.op}:{ev.fp}"
        if (ev.kind, ev.op, ev.fp) != (kind, op, fp):
            div = Divergence(
                req=self.req_id,
                cursor=self._idx,
                reason="boundary call mismatch",
                expected=expected,
                actual=actual,
            )
            self.divergences.append(div)
            raise DivergenceError(div)

        self._idx += 1
        return ev


@contextmanager
def socket_guard() -> Iterator[dict[str, int]]:
    """Patch socket.socket.connect/connect_ex to detect and block stray network access."""
    stats = {"connect_attempts": 0}
    orig_connect = socket.socket.connect
    orig_connect_ex = socket.socket.connect_ex

    def guarded_connect(self: socket.socket, address: Any) -> None:
        stats["connect_attempts"] += 1
        raise IsolationViolation(f"Blocked stray socket.connect to {address!r} during replay")

    def guarded_connect_ex(self: socket.socket, address: Any) -> int:
        stats["connect_attempts"] += 1
        raise IsolationViolation(f"Blocked stray socket.connect_ex to {address!r} during replay")

    socket.socket.connect = guarded_connect  # type: ignore[method-assign]
    socket.socket.connect_ex = guarded_connect_ex  # type: ignore[method-assign]
    try:
        yield stats
    finally:
        socket.socket.connect = orig_connect  # type: ignore[method-assign]
        socket.socket.connect_ex = orig_connect_ex  # type: ignore[method-assign]


class Replayer:
    """Re-executes recorded requests against an ASGI app in replay mode."""

    def __init__(self, app: Any) -> None:
        self.app = app

    async def replay(self, record: RequestRecord, failure: FailureInfo) -> ReplayReport:
        """Replay a single recorded failing request and classify the verdict."""
        if record.incomplete:
            return ReplayReport(
                verdict="Incomplete",
                signature_expected=failure.signature,
                divergences=[
                    Divergence(
                        req=record.req,
                        cursor=0,
                        reason="recorded request capture is incomplete",
                    )
                ],
            )

        req_events = [ev for ev in record.events if ev.kind == "request"]
        if not req_events:
            return ReplayReport(
                verdict="Incomplete",
                signature_expected=failure.signature,
                divergences=[
                    Divergence(
                        req=record.req,
                        cursor=0,
                        reason="missing recorded request event",
                    )
                ],
            )

        req_ev = req_events[0]
        cursor = ReplayCursor(record.req, record.events)
        prev_mode = get_mode()
        configure(mode="replay")
        cursor_token = set_replay_cursor(cursor)

        observed_sig: str | None = None
        divergence_caught = False
        fail_closed_error: str | None = None

        try:
            with socket_guard() as guard_stats:
                transport = httpx.ASGITransport(app=self.app, raise_app_exceptions=True)
                async with httpx.AsyncClient(transport=transport, base_url="http://replay.local") as client:
                    req_args = req_ev.args
                    headers = dict(req_args.get("headers") or {})
                    if req_args.get("had_auth"):
                        headers["authorization"] = "Bearer st-replay-token"
                    body = req_args.get("body")
                    method = str(req_args.get("method", "GET"))
                    path = str(req_args.get("path", "/"))

                    try:
                        if body is None:
                            await client.request(method, path, headers=headers)
                        elif isinstance(body, (dict, list)):
                            await client.request(method, path, headers=headers, json=body)
                        else:
                            await client.request(method, path, headers=headers, content=str(body).encode("utf-8"))
                    except DivergenceError:
                        divergence_caught = True
                    except (ReplayAdapterUnavailableError, ReplayIsolationError) as exc:
                        fail_closed_error = str(exc)
                    except Exception as exc:
                        observed_sig, _ = compute_signature(exc)
        finally:
            reset_replay_cursor(cursor_token)
            await aclose()
            configure(mode=prev_mode)

        unconsumed = cursor.remaining
        if fail_closed_error is not None:
            return ReplayReport(
                verdict="Diverged",
                signature_expected=failure.signature,
                signature_observed=observed_sig,
                divergences=[
                    Divergence(
                        req=record.req,
                        cursor=cursor.consumed,
                        reason=fail_closed_error,
                    )
                ],
                consumed_events=cursor.consumed,
                unconsumed_events=unconsumed,
                connect_attempts=guard_stats["connect_attempts"],
            )

        if divergence_caught or cursor.divergences:
            return ReplayReport(
                verdict="Diverged",
                signature_expected=failure.signature,
                signature_observed=observed_sig,
                divergences=cursor.divergences,
                consumed_events=cursor.consumed,
                unconsumed_events=unconsumed,
                connect_attempts=guard_stats["connect_attempts"],
            )

        if unconsumed > 0:
            return ReplayReport(
                verdict="Diverged",
                signature_expected=failure.signature,
                signature_observed=observed_sig,
                divergences=[
                    Divergence(
                        req=record.req,
                        cursor=cursor.consumed,
                        reason=f"{unconsumed} recorded boundary event(s) were not consumed",
                    )
                ],
                consumed_events=cursor.consumed,
                unconsumed_events=unconsumed,
                connect_attempts=guard_stats["connect_attempts"],
            )

        if observed_sig == failure.signature and guard_stats["connect_attempts"] == 0:
            verdict: Verdict = "Matched"
        else:
            verdict = "Diverged"

        return ReplayReport(
            verdict=verdict,
            signature_expected=failure.signature,
            signature_observed=observed_sig,
            divergences=[],
            consumed_events=cursor.consumed,
            unconsumed_events=0,
            connect_attempts=guard_stats["connect_attempts"],
        )
