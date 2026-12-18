"""Per-request context variables and recursion guard for Speedthinking."""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar, Token
from typing import TYPE_CHECKING, Iterator

if TYPE_CHECKING:
    from speedthinking.events import Event

_req_id_var: ContextVar[str | None] = ContextVar("st_req_id", default=None)
_staging_var: ContextVar[list[Event] | None] = ContextVar("st_staging", default=None)
_kind_ords_var: ContextVar[dict[str, int] | None] = ContextVar("st_kind_ords", default=None)
_in_recorder_var: ContextVar[bool] = ContextVar("st_in_recorder", default=False)


def enter_request(req_id: str) -> tuple[Token[str | None], Token[list[Event] | None], Token[dict[str, int] | None]]:
    """Bind a fresh request staging context and return reset tokens."""
    t_req = _req_id_var.set(req_id)
    t_stg = _staging_var.set([])
    t_ord = _kind_ords_var.set({})
    return t_req, t_stg, t_ord


def exit_request(
    tokens: tuple[Token[str | None], Token[list[Event] | None], Token[dict[str, int] | None]],
) -> None:
    """Restore context variables after a request completes."""
    t_req, t_stg, t_ord = tokens
    _req_id_var.reset(t_req)
    _staging_var.reset(t_stg)
    _kind_ords_var.reset(t_ord)


def get_req_id() -> str | None:
    """Return the active request ID, if any."""
    return _req_id_var.get()


def get_staging() -> list[Event] | None:
    """Return the active request event staging list, if any."""
    return _staging_var.get()


def next_ord(kind: str) -> int:
    """Increment and return the per-kind ordinal for the active request."""
    ords = _kind_ords_var.get()
    if ords is None:
        return 0
    val = ords.get(kind, 0)
    ords[kind] = val + 1
    return val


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
