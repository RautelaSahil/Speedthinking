"""Common boundary recording mechanism shared across all recording adapters."""

from __future__ import annotations

import time
from typing import Any, Awaitable, Callable, TypeVar

from speedthinking.context import RequestSession, get_session, is_in_recorder, recorder_guard
from speedthinking.matching import scope_var
from speedthinking.events import Event, EventKind, canonical_json, compute_fp

T = TypeVar("T")


class ReplayIsolationError(RuntimeError):
    """Raised when a recording adapter is invoked while ST_MODE=replay."""


def _error_snapshot(exc: BaseException) -> dict[str, Any]:
    return {
        "type": f"{type(exc).__module__}.{type(exc).__qualname__}",
        "msg": None,
    }


def fit_event_payload(
    *,
    args: dict[str, Any],
    result: dict[str, Any] | None,
    error: dict[str, Any] | None,
    max_event_bytes: int,
) -> tuple[dict[str, Any], dict[str, Any] | None, bool, int]:
    """Enforce max_event_bytes without ever producing invalid JSON."""
    payload = {"args": args, "result": result, "error": error}
    raw_len = len(canonical_json(payload))
    if raw_len <= max_event_bytes:
        return args, result, False, raw_len

    bounded_result = result
    bounded_args = args
    if bounded_result is not None:
        res_len = len(canonical_json(bounded_result))
        bounded_result = {"_truncated": True, "orig_bytes": res_len}
        raw_len = len(canonical_json({"args": bounded_args, "result": bounded_result, "error": error}))

    if raw_len > max_event_bytes:
        args_len = len(canonical_json(bounded_args))
        bounded_args = {"_truncated": True, "orig_bytes": args_len}
        raw_len = len(canonical_json({"args": bounded_args, "result": bounded_result, "error": error}))

    return bounded_args, bounded_result, True, raw_len


def _finalize_stage(
    session: RequestSession,
    *,
    kind: EventKind,
    op: str,
    args: dict[str, Any],
    args_incomplete: bool,
    fp: str,
    result: dict[str, Any] | None,
    result_incomplete: bool,
    error: dict[str, Any] | None,
    t_ns: int,
    dur_us: int,
) -> None:
    bounded_args, bounded_result, was_truncated, payload_bytes = fit_event_payload(
        args=args,
        result=result,
        error=error,
        max_event_bytes=session.max_event_bytes,
    )
    incomplete = args_incomplete or result_incomplete or was_truncated
    if was_truncated:
        session.truncated_events += 1
    if incomplete:
        session.incomplete = True

    event = Event(
        seq=session.next_seq(),
        req=session.req_id,
        ord=session.next_ord(kind),
        phase="incident",
        kind=kind,
        op=op,
        args=bounded_args,
        result=bounded_result,
        error=error,
        t_ns=t_ns,
        dur_us=dur_us,
        fp=fp,
        incomplete=incomplete,
    )
    session.try_stage(event, payload_bytes)


def _handle_recorder_failure(session: RequestSession | None, on_error: Callable[[], None] | None) -> None:
    if session is not None:
        session.degraded = True
        session.incomplete = True
    if on_error is not None:
        on_error()


def record_sync(
    *,
    mode: str,
    kind: EventKind,
    op: str,
    fn: Callable[[], T],
    capture_args: Callable[[], tuple[dict[str, Any], bool]],
    capture_result: Callable[[T], tuple[dict[str, Any] | None, bool]],
    on_recorder_error: Callable[[], None] | None = None,
) -> T:
    """Execute a synchronous dependency and record its boundary event safely."""
    if scope := scope_var.get():
        scope.cursor.fail("recording adapter used during replay")
    if mode == "replay":
        raise ReplayIsolationError(f"Recording adapter ({kind}.{op}) cannot execute in replay mode")

    if mode != "record" or is_in_recorder():
        return fn()

    session = get_session()
    if session is None:
        return fn()

    if session.budget_exhausted:
        session.dropped_events += 1
        session.incomplete = True
        return fn()

    prior_losses = session.losses
    args: dict[str, Any] = {}
    args_incomplete = False
    fp = ""
    pre_ok = False
    try:
        with recorder_guard():
            args, args_incomplete = capture_args()
            fp = compute_fp(kind, op, args)
            pre_ok = True
    except Exception:
        _handle_recorder_failure(session, on_recorder_error)

    t_ns = time.time_ns()
    start_perf = time.perf_counter_ns()
    caught_exc: BaseException | None = None
    value: T
    try:
        value = fn()
    except BaseException as exc:
        caught_exc = exc
        dur_us = (time.perf_counter_ns() - start_perf) // 1000
        try:
            with recorder_guard():
                if not pre_ok:
                    args = {"_capture_error": True}
                    args_incomplete = True
                    fp = compute_fp(kind, op, args)
                _finalize_stage(
                    session,
                    kind=kind,
                    op=op,
                    args=args,
                    args_incomplete=args_incomplete or session.losses != prior_losses,
                    fp=fp,
                    result=None,
                    result_incomplete=False,
                    error=_error_snapshot(exc),
                    t_ns=t_ns,
                    dur_us=dur_us,
                )
        except Exception:
            _handle_recorder_failure(session, on_recorder_error)
        raise

    dur_us = (time.perf_counter_ns() - start_perf) // 1000
    if caught_exc is None:
        try:
            with recorder_guard():
                if not pre_ok:
                    args = {"_capture_error": True}
                    args_incomplete = True
                    fp = compute_fp(kind, op, args)
                result, result_incomplete = capture_result(value)
                _finalize_stage(
                    session,
                    kind=kind,
                    op=op,
                    args=args,
                    args_incomplete=args_incomplete or session.losses != prior_losses,
                    fp=fp,
                    result=result,
                    result_incomplete=result_incomplete,
                    error=None,
                    t_ns=t_ns,
                    dur_us=dur_us,
                )
        except Exception:
            _handle_recorder_failure(session, on_recorder_error)

    return value


async def record_async(
    *,
    mode: str,
    kind: EventKind,
    op: str,
    fn: Callable[[], Awaitable[T]],
    capture_args: Callable[[], tuple[dict[str, Any], bool]],
    capture_result: Callable[[T], Awaitable[tuple[dict[str, Any] | None, bool]] | tuple[dict[str, Any] | None, bool]],
    on_recorder_error: Callable[[], None] | None = None,
) -> T:
    """Execute an async dependency and record its boundary event safely."""
    if scope := scope_var.get():
        scope.cursor.fail("recording adapter used during replay")
    if mode == "replay":
        raise ReplayIsolationError(f"Recording adapter ({kind}.{op}) cannot execute in replay mode")

    if mode != "record" or is_in_recorder():
        return await fn()

    session = get_session()
    if session is None:
        return await fn()

    if session.budget_exhausted:
        session.dropped_events += 1
        session.incomplete = True
        return await fn()

    prior_losses = session.losses
    args: dict[str, Any] = {}
    args_incomplete = False
    fp = ""
    pre_ok = False
    try:
        with recorder_guard():
            args, args_incomplete = capture_args()
            fp = compute_fp(kind, op, args)
            pre_ok = True
    except Exception:
        _handle_recorder_failure(session, on_recorder_error)

    t_ns = time.time_ns()
    start_perf = time.perf_counter_ns()
    try:
        value = await fn()
    except BaseException as exc:
        dur_us = (time.perf_counter_ns() - start_perf) // 1000
        try:
            with recorder_guard():
                if not pre_ok:
                    args = {"_capture_error": True}
                    args_incomplete = True
                    fp = compute_fp(kind, op, args)
                _finalize_stage(
                    session,
                    kind=kind,
                    op=op,
                    args=args,
                    args_incomplete=args_incomplete or session.losses != prior_losses,
                    fp=fp,
                    result=None,
                    result_incomplete=False,
                    error=_error_snapshot(exc),
                    t_ns=t_ns,
                    dur_us=dur_us,
                )
        except Exception:
            _handle_recorder_failure(session, on_recorder_error)
        raise

    dur_us = (time.perf_counter_ns() - start_perf) // 1000
    try:
        with recorder_guard():
            if not pre_ok:
                args = {"_capture_error": True}
                args_incomplete = True
                fp = compute_fp(kind, op, args)
            res_out = capture_result(value)
            if isinstance(res_out, tuple):
                result, result_incomplete = res_out
            else:
                result, result_incomplete = await res_out
            _finalize_stage(
                session,
                kind=kind,
                op=op,
                args=args,
                args_incomplete=args_incomplete or session.losses != prior_losses,
                fp=fp,
                result=result,
                result_incomplete=result_incomplete,
                error=None,
                t_ns=t_ns,
                dur_us=dur_us,
            )
    except Exception:
        _handle_recorder_failure(session, on_recorder_error)

    return value
