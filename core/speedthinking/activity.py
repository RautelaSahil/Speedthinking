"""Opt-in local diagnostics. Only fixed labels and recorder-generated IDs enter the queue."""
import atexit
from collections import deque
from datetime import datetime, timezone
import hashlib
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import queue
import re
import secrets
import threading


def destination(mode, root, base=None):
    target = ((os.getenv("ST_API_URL", "") if base is None else base).rstrip("/")
              if mode == "aws" else os.path.normcase(str(Path(root).resolve())))
    return mode + "-" + hashlib.sha256(target.encode()).hexdigest()[:16]


class Activity:
    def __init__(self, service, folder):
        self.instance = secrets.token_hex(6)
        self.service = service
        self.recent = deque(maxlen=100)
        self.lock = threading.Lock()
        self.pending = queue.Queue(256)
        self.dropped = 0
        self.sequence = 0
        self.last_quote = None
        self.last_write = None
        self.handlers = [] if os.environ.get("ST_BACKGROUND") == "1" else [logging.StreamHandler()]
        try:
            self.handlers.append(RotatingFileHandler(folder / (service + ".log"),
                                 maxBytes=1024 * 1024, backupCount=2, encoding="utf-8"))
        except OSError:
            self.dropped += 1
            if not self.handlers:
                self.handlers.append(logging.StreamHandler())
        self.worker = threading.Thread(target=self._write, daemon=True, name="st-activity")
        self.worker.start()

    def emit(self, event, **fields):
        # Reject imported identifiers and arbitrary labels from archive metadata.
        for name, pattern in (("req", r"r-[0-9]{1,20}"), ("trigger", r"r-[0-9]{1,20}"),
                              ("incident", r"ST-[a-f0-9]{8}"), ("digest", r"[a-f0-9]{64}")):
            value = fields.get(name)
            if value is not None and not re.fullmatch(pattern, str(value)):
                fields[name] = "unknown"
        row = dict(at=datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
                   service=self.service, instance=self.instance, event=event, **fields)
        with self.lock:
            self.sequence += 1
            row["seq"] = self.sequence
            if event == "request" and fields.get("eta"):
                self.last_quote = row
            if event == "archive_saved":
                self.last_write = row
            self.recent.append(row)
            try:
                self.pending.put_nowait(row)
            except queue.Full:
                self.dropped += 1

    def _write(self):
        while True:
            row = self.pending.get()
            if row is None:
                break
            line = " ".join(f"{k}={v}" for k, v in row.items() if v is not None)
            record = logging.LogRecord("speedthinking", logging.INFO, "", 0, line, (), None)
            for handler in self.handlers:
                try:
                    handler.handle(record)
                except Exception:
                    self.dropped += 1
        for handler in self.handlers:
            handler.close()

    def close(self):
        try:
            self.pending.put(None, timeout=.2)
        except queue.Full:
            return
        self.worker.join(timeout=1)


current = None


def start(service, folder):
    global current
    current = Activity(service, folder)
    atexit.register(current.close)


def log(event, **fields):
    if current is not None:
        try:
            current.emit(event, **fields)
        except Exception:
            # Never affect the recorder or its caller.
            pass


def snapshot(service):
    """Return a bounded snapshot without reading the log files."""
    stream = current
    if stream is None or stream.service != service:
        return []
    with stream.lock:
        rows = list(stream.recent)[-48:]
        first = rows[0]["seq"] if rows else 0
        for row in (stream.last_quote, stream.last_write):
            if row and row["seq"] < first:
                rows.insert(0, row)
    return project(rows, service, stream.instance)


# Both ends apply the same public field allowlist. No exception text, URLs,
# credentials, user input or unrecognised fields can enter the workspace.
_EVENTS = {
    "delivery": {"delivery_mode", "quote"},
    "dashboard": {"inbox_latest", "inbox_failed", "inbox_recovered", "replay_started", "replay_finished"},
    "shop": set("""request triggered window_closed failure_merged suppressed admission_dropped
        finalization_failed history_dropped post_dropped trigger_rejected recorder_error
        archive_saved checking_archive register s3_transfer complete checking_receipt upload_confirmed
        upload_failed upload_retry outbox_unavailable http_failed queue_full submit_errors
        oversize_packages quota_rejections write_errors assembly_errors abandoned""".split()),
}
_LABELS = {
    "route": {"/products/{sku}", "/orders/checkout", "/admin/inventory/adjust", "/admin/cache/refresh", "/login", "other"},
    "failure": {"TypeError", "ArithmeticError", "InventoryStateError", "DiscountExpiredError", "CancelledError", "HTTP5xx", "other"},
    "eta": {"present", "null", "unavailable"},
    "mode": {"ok", "slow", "null_eta"},
    "source": {"preview", "client"},
    "target": {"api", "s3"},
    "state": {"failed", "completed"},
    "verdict": {"Matched", "Diverged", "Resolved", "Incomplete"},
    "reason": set("""authentication_rejected out_of_stock_before_quote invalid_input missing_eta
        pending cooldown retention deadline shutdown timer_error post_count post_bytes configuration
        connection timeout api_auth s3_auth conflict http_error invalid_response disk invalid_archive""".split()),
}


def project(rows, service, instance):
    result = []
    if not isinstance(rows, list) or not isinstance(instance, str) or not re.fullmatch("[a-f0-9]{12}", instance):
        return result
    for row in rows[-50:]:
        if not isinstance(row, dict) or row.get("instance") != instance or row.get("service") != service:
            continue
        event, seq, at = row.get("event"), row.get("seq"), row.get("at")
        if not isinstance(event, str) or event not in _EVENTS.get(service, ()):
            continue
        if type(seq) is not int or not 0 < seq < 10**15 or not isinstance(at, str):
            continue
        try:
            if datetime.fromisoformat(at).astimezone(timezone.utc).isoformat(timespec="milliseconds") != at:
                continue
        except (ValueError, OverflowError, OSError):
            continue
        item = dict(at=at, service=service, instance=instance, seq=seq, event=event)
        for key, labels in _LABELS.items():
            if isinstance(row.get(key), str) and row[key] in labels:
                item[key] = row[key]
        for key in ("status", "ms", "dropped", "remaining_ms", "post", "attempt", "delay_ms", "size"):
            if type(row.get(key)) is int and 0 <= row[key] < 10**10:
                item[key] = row[key]
        for key, pattern in (("incident", r"ST-[a-f0-9]{8}"), ("req", r"r-[0-9]{1,20}"),
                             ("trigger", r"r-[0-9]{1,20}"),
                             ("calls", r"(?:auth|db|cache|clock|rand|http_out)(?:,(?:auth|db|cache|clock|rand|http_out)){0,31}")):
            if isinstance(row.get(key), str) and re.fullmatch(pattern, row[key]):
                item[key] = row[key]
        result.append(item)
    return result


def request_finished(record):
    if current is None:
        return
    try:
        route = "other"
        calls = []
        eta = None
        for item in record.events:
            if item.kind == "request":
                path = item.args.get("path", "")
                if path in ("/orders/checkout", "/admin/inventory/adjust", "/admin/cache/refresh", "/login"):
                    route = path
                elif path.startswith("/products/"):
                    route = "/products/{sku}"
            if item.kind in ("auth", "db", "cache", "http_out", "clock", "rand") and len(calls) < 32:
                calls.append(item.kind)
            if item.kind == "http_out" and item.args.get("url", "").endswith("/quote"):
                body = (item.result or {}).get("body")
                eta = "unavailable"
                if isinstance(body, dict) and "eta_days" in body:
                    eta = "null" if body["eta_days"] is None else "present"
        failure = record.exc_type
        if failure and failure not in _LABELS["failure"]:
            failure = "other"
        reason = None
        if route == "/orders/checkout":
            if record.status_code == 401:
                reason = "authentication_rejected"
            elif record.status_code == 409 and "http_out" not in calls:
                reason = "out_of_stock_before_quote"
            elif record.status_code == 422:
                reason = "invalid_input"
            elif eta == "null":
                reason = "missing_eta"
        log("request", req=record.req, route=route, status=record.status_code, failure=failure, reason=reason,
            ms=max(0, (record.ended_ns-record.started_ns)//1000000),
            calls=",".join(calls), eta=eta, dropped=record.dropped_events)
    except Exception:
        log("request_summary_failed")
