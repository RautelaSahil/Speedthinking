"""Pure ASGI STMiddleware with streaming support, failure precedence, and resource caps."""

from __future__ import annotations

import asyncio
import itertools
import threading
import time
from typing import Any, Awaitable, Callable

import orjson
from speedthinking.activity import log

from speedthinking.context import RequestSession, enter_session, exit_session, get_session, is_in_recorder, recorder_guard
from speedthinking.events import (
    Event,
    FailureInfo,
    RequestRecord,
    compute_fp,
    compute_http5xx_signature,
    compute_signature,
    response_class,
)
from speedthinking.recorder import fit_event_payload
from speedthinking.redact import (
    HTTP_IN_KEEP_FIELDS,
    HTTP_RESP_KEEP_FIELDS,
    filter_headers,
    mask_shape,
    redact_data,
    safe_path,
    count,
)
from speedthinking.runtime import (
    _db_request_scope,
    _inc_dropped_inflight,
    _inc_recorder_error,
    get_config,
    get_mode,
    get_sink,
)
from speedthinking.sinks import RecordSink
from speedthinking.controller import IncidentController

ASGIApp = Callable[
    [dict[str, Any], Callable[[], Awaitable[dict[str, Any]]], Callable[[dict[str, Any]], Awaitable[None]]],
    Awaitable[None],
]
OnRecordCallback = Callable[[RequestRecord, FailureInfo | None], None]


def _decode_json_body(raw: bytes) -> tuple[Any, bool]:
    if not raw:
        return None, False
    try:
        return orjson.loads(raw), False
    except Exception:
        return None, True


def report_exception(exc: BaseException) -> None:
    """Explicitly attach a handled exception to the active RequestSession (fail open)."""
    try:
        if get_mode() != "record" or is_in_recorder():
            return
        session = get_session()
        if session is None:
            return
        with recorder_guard():
            sig, frames = compute_signature(exc)
            failure = FailureInfo(
                signature=sig,
                exc_type=type(exc).__name__,
                msg_sanitized=None,
                frames=frames,
                req=session.req_id,
                status_code=500,
            )
            added = session.record_reported_failure(failure, exc)
            if not added or session.budget_exhausted:
                return
            args = {"exc_type": type(exc).__name__}
            fp = compute_fp("exception", "report", args)
            err = {"type": type(exc).__name__, "msg": None}
            bounded_args, _, was_trunc, payload_bytes = fit_event_payload(
                args=args,
                result=None,
                error=err,
                max_event_bytes=session.max_event_bytes,
            )
            if was_trunc:
                session.truncated_events += 1
                session.incomplete = True
            ev = Event(
                seq=session.next_seq(),
                req=session.req_id,
                ord=session.next_ord("exception"),
                phase="incident",
                kind="exception",
                op="report",
                args=bounded_args,
                error=err,
                t_ns=time.time_ns(),
                dur_us=0,
                fp=fp,
                incomplete=was_trunc,
            )
            session.try_stage(ev, payload_bytes)
    except Exception:
        _inc_recorder_error()


class STMiddleware:
    """Pure ASGI middleware managing request recording lifecycles and sinks."""

    def __init__(
        self,
        app: ASGIApp,
        *,
        sink: RecordSink | None = None,
        on_record: OnRecordCallback | None = None,
    ) -> None:
        self.app = app
        self._sink = sink
        self._on_record = on_record
        self._req_counter = itertools.count(1)
        self._inflight_lock = threading.Lock()
        self._inflight = 0
        self.recorder_errors = 0

    def _mark_error(self, session: RequestSession | None = None) -> None:
        log("recorder_error", req=session.req_id if session else None)
        self.recorder_errors += 1
        _inc_recorder_error()
        if session is not None:
            session.degraded = True
            session.incomplete = True

    def _try_acquire_inflight(self, max_inflight: int) -> bool:
        with self._inflight_lock:
            if self._inflight >= max_inflight:
                return False
            self._inflight += 1
            return True

    def _release_inflight(self) -> None:
        with self._inflight_lock:
            if self._inflight > 0:
                self._inflight -= 1

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        mode = get_mode()
        if mode == "replay":
            await self.app(scope, receive, send)
            return

        if mode != "record":
            with _db_request_scope():
                await self.app(scope, receive, send)
            return

        cfg = get_config()
        sink = self._sink if self._sink is not None else get_sink()
        controller = sink if isinstance(sink, IncidentController) else None

        def notify_admission(accepted: bool, entering: bool) -> None:
            if controller:
                try:
                    controller.admission(accepted, entering)
                except Exception:
                    self._mark_error()

        if not self._try_acquire_inflight(cfg.max_inflight_recorded):
            _inc_dropped_inflight()
            notify_admission(False, True)
            try:
                with _db_request_scope():
                    await self.app(scope, receive, send)
            finally:
                notify_admission(False, False)
            return

        started_mono = time.monotonic()
        notify_admission(True, True)
        req_id = f"r-{next(self._req_counter):03d}"
        session = RequestSession(
            req_id,
            config=cfg,
            max_staging_bytes=cfg.staging_bytes,
            max_event_bytes=cfg.max_event_bytes,
        )
        session_token = enter_session(session)
        started_ns = time.time_ns()

        method = str(scope.get("method", "GET"))
        path = str(scope.get("path", "/"))
        exclude_body = path in cfg.excluded_body_paths
        session.route = (method, path if path in cfg.public_paths else "")
        had_auth = False
        clean_path = "/_redacted"

        effective_body_cap = min(cfg.max_body_bytes, max(512, cfg.max_event_bytes - 1024))
        req_body_chunks: list[bytes] = []
        req_buffered_bytes = 0
        req_total_bytes = 0
        req_emitted = False

        resp_status: int | None = None
        resp_content_type: str = ""
        resp_body_chunks: list[bytes] = []
        resp_buffered_bytes = 0
        resp_total_bytes = 0
        resp_emitted = False

        def _stage_event(
            *,
            kind: str,
            op: str,
            args: dict[str, Any],
            result: dict[str, Any] | None = None,
            error: dict[str, Any] | None = None,
            t_ns: int,
            dur_us: int = 0,
            incomplete: bool = False,
        ) -> None:
            if session.budget_exhausted:
                session.dropped_events += 1
                session.incomplete = True
                return
            fp = compute_fp(kind, op, args)
            bounded_args, bounded_result, was_trunc, payload_bytes = fit_event_payload(
                args=args,
                result=result,
                error=error,
                max_event_bytes=session.max_event_bytes,
            )
            ev_incomplete = incomplete or was_trunc
            if was_trunc:
                session.truncated_events += 1
            if ev_incomplete:
                session.incomplete = True
            ev = Event(
                seq=session.next_seq(),
                req=session.req_id,
                ord=session.next_ord(kind),
                phase="incident",
                kind=kind,  # type: ignore[arg-type]
                op=op,
                args=bounded_args,
                result=bounded_result,
                error=error,
                t_ns=t_ns,
                dur_us=dur_us,
                fp=fp,
                incomplete=ev_incomplete,
            )
            session.try_stage(ev, payload_bytes)

        def _emit_request_event() -> None:
            nonlocal req_emitted, had_auth, clean_path
            if req_emitted:
                return
            req_emitted = True
            try:
                with recorder_guard():
                    raw = b"".join(req_body_chunks)
                    req_body_chunks.clear()
                    prior_losses = session.losses
                    clean_path = safe_path(path)
                    headers_filtered, had_auth = filter_headers(scope.get("headers", []))
                    args: dict[str, Any] = {
                        "method": method,
                        "path": clean_path,
                        "headers": headers_filtered,
                        "had_auth": had_auth,
                    }
                    incomplete = False
                    if exclude_body:
                        args["body"] = None
                        args["body_excluded"] = True
                        incomplete = True
                    elif req_total_bytes > effective_body_cap:
                        args["body"] = None
                        args["body_truncated"] = True
                        args["orig_bytes"] = req_total_bytes
                        incomplete = True
                    else:
                        parsed, unsupported = _decode_json_body(raw)
                        if unsupported:
                            args["body"] = None
                            args["body_unsupported"] = True
                            incomplete = True
                        else:
                            args["body"] = redact_data(parsed, keep_fields=HTTP_IN_KEEP_FIELDS)
                    incomplete |= session.losses != prior_losses
                    del raw
                    _stage_event(
                        kind="request",
                        op=method,
                        args=args,
                        t_ns=started_ns,
                        dur_us=0,
                        incomplete=incomplete,
                    )
            except Exception:
                req_body_chunks.clear()
                self._mark_error(session)

        def _emit_response_event(ended_ns: int) -> None:
            nonlocal resp_emitted
            if resp_emitted:
                return
            resp_emitted = True
            try:
                with recorder_guard():
                    raw = b"".join(resp_body_chunks)
                    resp_body_chunks.clear()
                    prior_losses = session.losses
                    status = resp_status if resp_status is not None else 200
                    args = {"status_code": status}
                    result: dict[str, Any] = {}
                    incomplete = False
                    if exclude_body:
                        result["body"] = None
                        result["body_excluded"] = True
                        incomplete = True
                    elif resp_total_bytes > effective_body_cap:
                        result["body"] = None
                        result["body_truncated"] = True
                        result["orig_bytes"] = resp_total_bytes
                        incomplete = True
                    else:
                        parsed, unsupported = _decode_json_body(raw)
                        if unsupported:
                            if resp_content_type.startswith("text/"):
                                count("mask_shape")
                                result["body"] = mask_shape(raw.decode("utf-8", errors="replace"))
                            else:
                                result["body"] = None
                                result["body_unsupported"] = True
                                incomplete = True
                        else:
                            result["body"] = (
                                redact_data(parsed, keep_fields=HTTP_RESP_KEEP_FIELDS, scope="response.body")
                                if parsed is not None
                                else None
                            )
                    incomplete |= session.losses != prior_losses
                    del raw
                    _stage_event(
                        kind="response",
                        op="send",
                        args=args,
                        result=result,
                        t_ns=ended_ns,
                        dur_us=(ended_ns - started_ns) // 1000,
                        incomplete=incomplete,
                    )
            except Exception:
                resp_body_chunks.clear()
                self._mark_error(session)

        async def wrapped_receive() -> dict[str, Any]:
            nonlocal req_buffered_bytes, req_total_bytes
            message = await receive()
            try:
                msg_type = message.get("type")
                if msg_type == "http.request":
                    chunk = message.get("body", b"")
                    if chunk:
                        req_total_bytes += len(chunk)
                        if not exclude_body and not session.budget_exhausted and req_buffered_bytes < effective_body_cap:
                            take = chunk[: effective_body_cap - req_buffered_bytes]
                            req_body_chunks.append(take)
                            req_buffered_bytes += len(take)
                    if not message.get("more_body", False):
                        _emit_request_event()
                elif msg_type == "http.disconnect":
                    _emit_request_event()
            except Exception:
                self._mark_error(session)
            return message

        async def wrapped_send(message: dict[str, Any]) -> None:
            nonlocal resp_status, resp_content_type, resp_buffered_bytes, resp_total_bytes
            msg_type = message.get("type")
            try:
                if msg_type == "http.response.start":
                    _emit_request_event()
                    resp_status = int(message.get("status", 200))
                    for hk, hv in message.get("headers", []):
                        hk_s = hk.decode("latin-1").lower() if isinstance(hk, bytes) else str(hk).lower()
                        if hk_s == "content-type":
                            hv_s = hv.decode("latin-1").lower() if isinstance(hv, bytes) else str(hv).lower()
                            resp_content_type = hv_s
                            break
                elif msg_type == "http.response.body":
                    chunk = message.get("body", b"")
                    if chunk:
                        resp_total_bytes += len(chunk)
                        if not exclude_body and not session.budget_exhausted and resp_buffered_bytes < effective_body_cap:
                            take = chunk[: effective_body_cap - resp_buffered_bytes]
                            resp_body_chunks.append(take)
                            resp_buffered_bytes += len(take)
                    if not message.get("more_body", False):
                        _emit_response_event(time.time_ns())
            except Exception:
                self._mark_error(session)
            await send(message)

        try:
            with _db_request_scope():
                await self.app(scope, wrapped_receive, wrapped_send)
        except asyncio.CancelledError:
            session.cancelled = True
            try:
                _emit_request_event()
                with recorder_guard():
                    _stage_event(
                        kind="exception",
                        op="cancel",
                        args={"exc_type": "CancelledError"},
                        error={"type": "asyncio.CancelledError", "msg": None},
                        t_ns=time.time_ns(),
                        dur_us=(time.time_ns() - started_ns) // 1000,
                    )
            except Exception:
                self._mark_error(session)
            raise
        except BaseException as exc:
            try:
                _emit_request_event()
                with recorder_guard():
                    sig, frames = compute_signature(exc)
                    session.terminal_failure = FailureInfo(
                        signature=sig,
                        exc_type=type(exc).__name__,
                        msg_sanitized=None,
                        frames=frames,
                        req=session.req_id,
                        status_code=500,
                    )
                    _stage_event(
                        kind="exception",
                        op="raise",
                        args={"exc_type": type(exc).__name__},
                        error={"type": type(exc).__name__, "msg": None},
                        t_ns=time.time_ns(),
                        dur_us=(time.time_ns() - started_ns) // 1000,
                    )
            except Exception:
                self._mark_error(session)
            raise
        finally:
            ended_ns = time.time_ns()
            notify_admission(True, False)
            emitted = False
            try:
                req_body_chunks.clear()
                resp_body_chunks.clear()
                _emit_request_event()
                if (
                    not session.cancelled
                    and session.terminal_failure is None
                    and resp_status is not None
                    and not resp_emitted
                ):
                    _emit_response_event(ended_ns)

                with recorder_guard():
                    if (
                        not session.cancelled
                        and resp_status is not None
                        and resp_status >= 500
                        and session.terminal_failure is None
                        and not session.reported_failures
                    ):
                        session.http5xx_failure = FailureInfo(
                            signature=compute_http5xx_signature(clean_path, resp_status),
                            exc_type="HTTP5xx",
                            msg_sanitized=None,
                            frames=[],
                            req=session.req_id,
                            status_code=resp_status,
                        )

                    primary_failure, associated_failures = session.resolve_failures()
                    final_status = (
                        500
                        if session.terminal_failure is not None
                        else resp_status
                    )
                    exc_type = (
                        primary_failure.exc_type
                        if primary_failure is not None
                        else ("CancelledError" if session.cancelled else None)
                    )
                    record = RequestRecord(
                        req=session.req_id,
                        phase="incident",
                        started_ns=started_ns,
                        ended_ns=ended_ns,
                        started_mono=started_mono,
                        response_class=response_class(resp_content_type, resp_total_bytes) if resp_emitted else None,
                        events=list(session.events),
                        had_auth=had_auth,
                        status_code=final_status,
                        exc_type=exc_type,
                        cancelled=session.cancelled,
                        incomplete=session.incomplete,
                        degraded=session.degraded,
                        dropped_events=session.dropped_events,
                        truncated_events=session.truncated_events,
                        redactions=session.redactions,
                        essential_redaction=session.essential_redaction,
                        approx_bytes=session.staging_bytes + 256,
                        associated_failures=associated_failures,
                    )
                    sink.emit(record, primary_failure)
                    emitted = True
                    if self._on_record is not None:
                        self._on_record(record, primary_failure)
            except Exception:
                self._mark_error(session)
                if controller and not emitted:
                    try:
                        controller.lost()
                    except Exception:
                        self._mark_error(session)
            finally:
                exit_session(session_token)
                self._release_inflight()
