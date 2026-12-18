"""Request recording session lifecycle, context variables, and recursion guard."""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar, Token
from typing import TYPE_CHECKING, Iterator

from speedthinking.config import STConfig

if TYPE_CHECKING:
    from speedthinking.events import Event, FailureInfo


class RequestSession:
    """Mutable per-request recording state bound for one request lifecycle."""

    def __init__(
        self,
        req_id: str,
        *,
        config: STConfig | None = None,
        max_staging_bytes: int = 256 * 1024,
        max_event_bytes: int = 16 * 1024,
    ) -> None:
        self.req_id = req_id
        self.config = config or STConfig()
        self.route = ("", "")
        self.redactions: dict[str, int] = {}
        self.essential_redaction: list[str] = []
        self.losses = 0
        self.max_staging_bytes = max_staging_bytes
        self.max_event_bytes = max_event_bytes
        self.events: list[Event] = []
        self.staging_bytes: int = 0
        self.budget_exhausted: bool = False
        self.dropped_events: int = 0
        self.truncated_events: int = 0
        self.incomplete: bool = False
        self.degraded: bool = False
        self.terminal_failure: FailureInfo | None = None
        self.reported_failures: list[FailureInfo] = []
        self.http5xx_failure: FailureInfo | None = None
        self.cancelled: bool = False
        self._seq: int = 0
        self._kind_ords: dict[str, int] = {}
        self._reported_exc_ids: set[int] = set()

    def _reserve_metadata(self, size: int) -> bool:
        if self.staging_bytes + size > self.max_staging_bytes:
            self.incomplete = self.budget_exhausted = True
            return False
        self.staging_bytes += size
        return True

    def count_rule(self, rule: str) -> None:
        # Reserve space for the label, separators and counter once.
        if rule in self.redactions or self._reserve_metadata(len(rule) + 24):
            self.redactions[rule] = self.redactions.get(rule, 0) + 1

    def lose(self, path: str | None = None) -> None:
        """Only SDK-defined or configured labels may enter the report."""
        self.incomplete = True
        self.losses += 1
        if path and path not in self.essential_redaction and self._reserve_metadata(len(path.encode()) + 4):
            self.essential_redaction.append(path)

    def next_seq(self) -> int:
        """Allocate the next strictly monotonic sequence number for this request."""
        val = self._seq
        self._seq += 1
        return val

    def next_ord(self, kind: str) -> int:
        """Allocate the next per-kind ordinal for this request."""
        val = self._kind_ords.get(kind, 0)
        self._kind_ords[kind] = val + 1
        return val

    def try_stage(self, event: Event, approx_bytes: int) -> bool:
        """Append event if within staging byte budget; otherwise mark exhausted."""
        if self.budget_exhausted or (self.staging_bytes + approx_bytes) > self.max_staging_bytes:
            self.budget_exhausted = True
            self.dropped_events += 1
            self.incomplete = True
            return False
        self.events.append(event)
        self.staging_bytes += approx_bytes
        return True

    def record_reported_failure(self, failure: FailureInfo, exc: BaseException) -> bool:
        """Record an explicitly reported exception unless already reported on this session."""
        exc_id = id(exc)
        if exc_id in self._reported_exc_ids:
            return False
        self._reported_exc_ids.add(exc_id)
        self.reported_failures.append(failure)
        return True

    def resolve_failures(self) -> tuple[FailureInfo | None, list[FailureInfo]]:
        """Return (primary_failure, associated_failures) using strict failure precedence."""
        candidates: list[FailureInfo] = []
        if self.terminal_failure is not None:
            candidates.append(self.terminal_failure)
        candidates.extend(self.reported_failures)
        if self.http5xx_failure is not None:
            candidates.append(self.http5xx_failure)

        if not candidates:
            return None, []
        return candidates[0], candidates[1:]


_session_var: ContextVar[RequestSession | None] = ContextVar("st_session", default=None)
_in_recorder_var: ContextVar[bool] = ContextVar("st_in_recorder", default=False)


def enter_session(session: RequestSession) -> Token[RequestSession | None]:
    """Bind a RequestSession to the current context and return the reset token."""
    return _session_var.set(session)


def exit_session(token: Token[RequestSession | None]) -> None:
    """Restore the previous RequestSession context."""
    _session_var.reset(token)


def get_session() -> RequestSession | None:
    """Return the active RequestSession, if any."""
    return _session_var.get()


def is_in_recorder() -> bool:
    """Return True when execution is currently inside recorder internals."""
    return _in_recorder_var.get()


@contextmanager
def recorder_guard() -> Iterator[None]:
    """Mark execution as inside recorder internals to prevent recursive capture."""
    token = _in_recorder_var.set(True)
    try:
        yield
    finally:
        _in_recorder_var.reset(token)
