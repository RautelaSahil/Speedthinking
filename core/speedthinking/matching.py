"""Strict per-request replay state shared by all boundary adapters."""
from __future__ import annotations

import sqlite3
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import dataclass
from typing import Any, NoReturn

import httpx
from pydantic import BaseModel

from .events import BOUNDARY_KINDS, Event, compute_fp

ERROR_TYPES = {
    "db": {"sqlite3." + cls.__name__: cls for cls in
           (sqlite3.IntegrityError, sqlite3.OperationalError, sqlite3.DatabaseError)},
    "http_out": {"httpx." + cls.__name__: cls for cls in
                 (httpx.ReadTimeout, httpx.ConnectError, httpx.ConnectTimeout, httpx.ReadError)},
}


class Divergence(BaseModel):
    req: str
    cursor: int
    reason: str
    expected: str | None = None
    actual: str | None = None


class DivergenceError(BaseException):
    def __init__(self, divergence: Divergence):
        self.divergence = divergence
        super().__init__(divergence.reason)


class UnsupportedRecording(Exception):
    pass


class ReplayCursor:
    def __init__(self, req_id: str, events: list[Event]):
        self.req_id = req_id
        self._events = [e for e in events if e.kind in BOUNDARY_KINDS]
        self._idx = 0
        self.divergences: list[Divergence] = []
        self.unsupported: str | None = None
        self.matched: list[Event] = []

    @property
    def consumed(self):
        return self._idx

    @property
    def remaining(self):
        return len(self._events) - self._idx

    def fail(self, reason, expected=None, actual=None) -> NoReturn:
        if not self.divergences:
            self.divergences.append(Divergence(req=self.req_id, cursor=self._idx,
                                               reason=reason, expected=expected, actual=actual))
        raise DivergenceError(self.divergences[0])

    def consume(self, kind: str, op: str, fp: str, args=None) -> Event | None:
        if self.divergences:
            raise DivergenceError(self.divergences[0])
        if self.unsupported:
            raise UnsupportedRecording(self.unsupported)
        actual = f"{kind}:{op}:{fp}"
        if not self.remaining:
            self.fail("unexpected boundary call; recorded events exhausted", actual=actual)
        event = self._events[self._idx]
        if (kind, op, fp) != (event.kind, event.op, event.fp):
            self.fail("boundary call mismatch", f"{event.kind}:{event.op}:{event.fp}", actual)
        self._idx += 1
        self.matched.append(event)
        return event


@dataclass
class ReplayScope:
    cursor: ReplayCursor
    http: httpx.AsyncClient
    executing: bool = False
    closed: bool = False
    in_transaction: bool = False


scope_var: ContextVar[ReplayScope | None] = ContextVar("st_replay_scope", default=None)


def boundary(kind: str, op: str, args: dict[str, Any], *, request=None) -> dict:
    scope = scope_var.get()
    if scope is None or scope.closed:
        raise RuntimeError("Missing replay scope or closed request")
    cursor = scope.cursor
    if not scope.executing:
        cursor.fail("dependency used outside request execution")
    try:
        fp = compute_fp(kind, op, args)
    except Exception:
        cursor.fail("unsupported boundary arguments")
    event = cursor.consume(kind, op, fp, args)
    if event is None:  # verification-only effect, never a result-bearing call
        return {}
    if event.error is not None:
        error = ERROR_TYPES.get(kind, {}).get(event.error.get("type"))
        if error is None:
            cursor.unsupported = "unsupported recorded dependency error"
            raise UnsupportedRecording(cursor.unsupported)
        if kind == "http_out":
            raise error("recorded dependency error", request=request)
        raise error("recorded dependency error")
    if event.result is None:
        cursor.unsupported = "missing boundary result"
        raise UnsupportedRecording(cursor.unsupported)
    return deepcopy(event.result)
