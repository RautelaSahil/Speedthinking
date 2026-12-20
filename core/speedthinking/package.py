"""Read bounded M2 archives without extraction or application imports."""
from __future__ import annotations

import gzip
import hashlib
import io
import json
import math
from pathlib import Path
import re
import tarfile
import zlib
from collections import Counter
from dataclasses import dataclass

from .events import Event, FailureInfo, RequestRecord, compute_fp, compute_http5xx_signature
from .matching import ERROR_TYPES
from .redact import (HTTP_IN_KEEP_FIELDS, HTTP_OUT_REQ_KEEP_FIELDS, HTTP_OUT_RESP_KEEP_FIELDS,
                     HTTP_RESP_KEEP_FIELDS, SQL_ALLOWLIST, normalize_sql)
from .runtime import get_config

MAX_COMPRESSED = 5 << 20
MAX_EXPANDED = 64 << 20
MAX_MEMBER = 48 << 20
MAX_METADATA = 8 << 20
MAX_LINE = 256 << 10
MAX_EVENTS = 100_000
MAX_DEPTH = 32
MAX_INTERVAL_REQUESTS = 4096
MEMBERS = {"manifest.json", "failure.json", "events.jsonl", "capture-report.json"}
OPERATIONS = {
    "auth": {"verify"}, "clock": {"now", "monotonic"}, "rand": {"random", "hex"},
    "db": {"query", "execute", "begin", "commit", "rollback"},
    "cache": {"get", "set", "delete"}, "http_out": {"POST", "GET", "PUT", "PATCH", "DELETE"},
    "request": {"POST", "GET", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"},
    "response": {"send"}, "exception": {"raise", "report", "cancel"},
}


class InvalidPackage(ValueError):
    def __init__(self, reason, code="INVALID_ARCHIVE"):
        super().__init__(reason)
        self.code = code
        self.coverage = {}


def require(condition, reason="invalid package structure", code="INVALID_ARCHIVE"):
    if not condition:
        raise InvalidPackage(reason, code)


def needed(condition, reason="invalid or missing operation data"):
    require(condition, reason, "MISSING_REQUIRED_INPUT")


@dataclass
class Step:
    record: RequestRecord
    request: Event
    response: Event | None
    failure: FailureInfo | None


@dataclass
class Package:
    trigger: RequestRecord
    failure: FailureInfo
    coverage: dict
    steps: list[Step]
    incident_id: str = ""
    events_sha256: str = ""
    created_at: str = ""
    repeat_count: int = 0


def _object(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs), "duplicate JSON key")
    return obj


def _finite(value):
    number = float(value)
    require(math.isfinite(number), "non-finite number")
    return number


def _json(raw):
    obj = json.loads(raw.decode("utf-8"), object_pairs_hook=_object,
                     parse_float=_finite, parse_constant=_finite)
    require(type(obj) is dict)
    stack = [(obj, 1)]
    while stack:
        value, depth = stack.pop()
        require(depth <= MAX_DEPTH, "JSON depth limit")
        children = value.values() if isinstance(value, dict) else value
        stack.extend((item, depth+1) for item in children if isinstance(item, (dict, list)))
    return obj


def _members(path):
    # M2 emits plain USTAR. Read exactly four headers so extension records
    # cannot trigger unbounded decompression inside tarfile.
    with Path(path).open("rb") as src:
        compressed = src.read(MAX_COMPRESSED + 1)
    require(len(compressed) <= MAX_COMPRESSED, "compressed archive limit")
    root = None
    files = {}
    with gzip.GzipFile(fileobj=io.BytesIO(compressed)) as stream:
        for _ in range(4):
            info = tarfile.TarInfo.frombuf(stream.read(512), "utf-8", "strict")
            require(info.type in (tarfile.REGTYPE, tarfile.AREGTYPE) and not info.linkname)
            folder, name = info.name.split("/")
            require(re.fullmatch(r"ST-[0-9a-f]{8}", folder) and folder == (root or folder))
            root = folder
            require(name in MEMBERS and name not in files, "unexpected archive member")
            limit = MAX_MEMBER if name == "events.jsonl" else min(MAX_METADATA, MAX_MEMBER)
            padded = (info.size + 511) // 512 * 512
            require(0 <= info.size <= limit and stream.tell()+padded <= MAX_EXPANDED, "member size limit")
            data = stream.read(info.size)
            require(len(data) == info.size and not any(stream.read(padded-info.size)))
            files[name] = data
        # Consume the gzip trailer (CRC) and reject hidden trailing members.
        require(stream.tell()+1024 <= MAX_EXPANDED and stream.read(1024) == bytes(1024))
        while True:
            chunk = stream.read(min(65536, MAX_EXPANDED-stream.tell()+1))
            require(stream.tell() <= MAX_EXPANDED and not any(chunk), "invalid archive padding")
            if not chunk:
                break
    return root, files


def _number(value):
    return type(value) in (int, float) and math.isfinite(value)


def _operation(event, generated=()):
    kind, op, a, r = event.kind, event.op, event.args, event.result
    require(op in OPERATIONS[kind], "unsupported trigger operation", "UNSUPPORTED_TRIGGER_OPERATION")
    for payload in (a, r):
        if payload is not None:
            needed(not any(payload.get(key) for key in
                           ("_truncated", "_capture_error", "body_truncated", "body_unsupported",
                            "body_excluded", "params_excluded", "rows_excluded")),
                   "boundary payload was not fully recorded")
    if kind == "request":
        path = a.get("path")
        needed(isinstance(path, str) and path.startswith("/") and not path.startswith("//")
               and not re.search(r"[\\?#%\s\x00-\x1f]", path) and ".." not in path.split("/"),
               "invalid inbound path")
        needed(a.get("method") == op and type(a.get("had_auth")) is bool and "body" in a
               and r is None and event.error is None)
        needed(isinstance(a.get("headers"), dict) and all(
            k in {"accept", "content-type", "content-length", "x-request-id"} and
            isinstance(v, str) and v.isascii() and v.isprintable() for k, v in a["headers"].items()))
        return
    if kind == "exception":
        needed(isinstance(event.error, dict) and type(a.get("exc_type")) is str
               and event.error.get("type") == a["exc_type"] and r is None)
        return
    if kind == "response":
        needed(type(a.get("status_code")) is int and 100 <= a["status_code"] <= 599
               and isinstance(r, dict) and "body" in r and event.error is None)
        return

    if kind == "auth":
        needed(set(a) == {"has_token"} and type(a["has_token"]) is bool)
    elif kind == "db" and op in ("query", "execute"):
        sql = a.get("sql")
        needed(isinstance(sql, str) and normalize_sql(sql) == sql)
        require(sql in SQL_ALLOWLIST, "unregistered SQL", "UNSUPPORTED_TRIGGER_OPERATION")
        table, fields, columns = SQL_ALLOWLIST[sql]
        needed(bool(columns) == (op == "query") and isinstance(a.get("params"), list)
               and len(a["params"]) == len(fields))
        for field, value in zip(fields, a["params"]):
            if field in ("qty", "delta"):
                needed(type(value) is int)
            elif field in ("total", "created_at"):
                needed(_number(value))
            else:
                needed(type(value) is str)
        if table == "orders" and "id" in fields:
            require(a["params"][fields.index("id")] in generated,
                    "generated order ID cannot be reconstructed", "UNSUPPORTED_TRANSFORMATION")
    elif kind == "cache":
        needed(isinstance(a.get("key"), str) and a["key"].startswith("stock:")
               and a["key"][6:] in get_config().public_skus, "unknown stock cache key")
        if op == "set":
            needed("value" in a and _number(a.get("ttl_s")))
    elif kind == "http_out":
        needed(a.get("method") == op and isinstance(a.get("url"), str) and "body" in a)
    elif kind == "rand" and op == "hex":
        needed(type(a.get("nbytes")) is int and 0 <= a["nbytes"] <= MAX_LINE // 2)
    else:
        needed(not a)
    if event.error is not None:
        require(r is None and isinstance(event.error.get("type"), str)
                and event.error["type"] in ERROR_TYPES.get(kind, {}),
                "unsupported dependency exception", "UNSUPPORTED_TRIGGER_OPERATION")
        return
    needed(isinstance(r, dict))
    if kind == "auth":
        claims = r.get("claims")
        needed(type(r.get("valid")) is bool and type(r.get("expired")) is bool
               and not (r["valid"] and r["expired"]) and _number(r.get("age_s"))
               and _number(r.get("ttl_remaining_s")) and type(claims) is dict
               and set(claims) <= {"sub", "scope", "role"} and all(type(v) is str for v in claims.values()))
        needed((r["valid"] and a["has_token"] and re.fullmatch(r"id_[0-9a-f]{16}", claims.get("sub", "")))
               or (not r["valid"] and not claims))
        needed(claims.get("role", "customer") in ("customer", "admin") and claims.get("scope", "shop") == "shop")
    elif kind == "clock":
        needed(type(r.get("value")) is float and _number(r["value"]))
    elif kind == "rand":
        value = r.get("value")
        if op == "hex":
            needed(isinstance(value, str) and len(value) == 2*a["nbytes"] and re.fullmatch("[0-9a-f]*", value))
        else:
            needed(type(value) is float and 0 <= value < 1)
    elif kind == "db" and op in ("query", "execute"):
        needed(type(r.get("rowcount")) is int)
        if op == "query":
            needed(type(r.get("rows")) is list and r["rowcount"] == len(r["rows"]))
            for row in r["rows"]:
                needed(type(row) is dict and set(row) == set(columns))
                for key, value in row.items():
                    if key in ("stock", "version"):
                        needed(type(value) is int)
                    elif key in ("expires_at", "pct", "price"):
                        needed(_number(value))
                    else:
                        needed(type(value) is str)
    elif kind == "cache" and op == "get":
        needed("value" in r and r.get("hit") is (r["value"] is not None))
    elif kind == "http_out":
        needed(type(r.get("status_code")) is int and 100 <= r["status_code"] <= 599 and "body" in r)
        if op == "POST" and a["url"].endswith("/quote") and 200 <= r["status_code"] < 300:
            body = r["body"]
            needed(type(body) is dict and "eta_days" in body and
                   (body["eta_days"] is None or _number(body["eta_days"])), "missing or invalid ETA")
    else:
        needed(r.get("ok") is True)


def _essential_fields(request, events):
    """Archived loss flags plus any stricter, locally declared operation policy."""
    cfg = get_config()
    route = request.args["method"], request.args["path"]
    rules = [(scope, field, nullable) for method, path, scope, field, nullable in cfg.essential_fields
             if (method, path) == route]
    if not rules:
        return
    parts = [("request.body", request.args["body"], HTTP_IN_KEEP_FIELDS)]
    for e in events:
        if e.kind == "http_out" and e.args["url"].endswith("/quote"):
            parts.append(("http_out.quote.request", e.args["body"], HTTP_OUT_REQ_KEEP_FIELDS))
            if e.result and 200 <= e.result["status_code"] < 300:
                parts.append(("http_out.quote.response", e.result["body"], HTTP_OUT_RESP_KEEP_FIELDS))
        if e.kind == "response" and e.result:
            parts.append(("response.body", e.result.get("body"), HTTP_RESP_KEEP_FIELDS))
    for scope, body, keep in parts:
        for boundary, field, nullable in rules:
            if scope != boundary:
                continue
            needed(type(body) is dict and field in body, "missing essential field")
            if body[field] is None:
                needed(nullable, "unexpected null essential field")
                continue
            identity = field in {"email", "customer_id", "user_id"} and any(
                (m, p) == route and key == f"{scope}.{field}" and use == "equality"
                for m, p, key, use in cfg.identity_uses)
            delta = field == "delta" and route == ("POST", "/admin/inventory/adjust")
            require(field in keep or identity or delta, "essential transformation loses information",
                    "UNSUPPORTED_TRANSFORMATION")


def validate_trigger(record, failure, *, primary=True):
    events = record.events
    needed(not (record.incomplete or record.degraded or record.essential_redaction
                or record.dropped_events or record.truncated_events or any(e.incomplete for e in events)),
           "incomplete trigger")
    requests = [e for e in events if e.kind == "request"]
    needed(len(requests) == 1 and (failure is None or failure.req == record.req), "missing or ambiguous request")
    generated = set()
    for event in events:
        _operation(event, generated)
        if (event.kind == "rand" and event.op == "hex" and event.args == {"nbytes": 4}
                and event.result and requests[0].op == "POST"
                and requests[0].args.get("path") == "/orders/checkout"):
            generated.add("ord-" + event.result["value"])
    needed(sum(e.kind == "response" for e in events) <= 1, "ambiguous response")
    _essential_fields(requests[0], events)
    raises = [e for e in events if e.kind == "exception" and e.op == "raise"]
    if failure is None:
        require(not any(e.kind == "exception" for e in events)
                and any(e.kind == "response" and e.args["status_code"] < 500 for e in events),
                "missing normal outcome", "MISSING_REQUEST_OUTCOMES")
    elif failure.exc_type == "HTTP5xx":
        responses = [e for e in events if e.kind == "response"]
        require(not any(e.kind == "exception" for e in events) and len(responses) == 1
                and responses[0].args["status_code"] == failure.status_code >= 500
                and compute_http5xx_signature(requests[0].args["path"], failure.status_code) == failure.signature,
                "ambiguous HTTP failure", "UNSUPPORTED_FAILURE_MODE")
    else:
        require(len(raises) == 1 and raises[0].args.get("exc_type") == failure.exc_type
                and (failure.frames or not primary) and failure.status_code == 500
                and not any(e.op == "cancel" for e in events),
                "primary exception was handled or ambiguous", "UNSUPPORTED_FAILURE_MODE")
    return requests[0]


def _interval_step(record, row, primary):
    response = next((e for e in record.events if e.kind == "response"), None)
    status = response.args.get("status_code") if response else None
    outcome = row.get("outcome")
    failure = primary
    if outcome is None:
        # Legacy failure counts cannot identify a particular failed request.
        if not primary:
            require(not any(e.kind == "exception" for e in record.events)
                    and type(status) is int and status < 500,
                    "legacy failure lacks per-request evidence", "MISSING_REQUEST_OUTCOMES")
            body = (response.result or {}).get("body")
            # A legacy string can be masked text or a JSON string. Only
            # require the class when the stored value establishes it.
            record.response_class = "json" if type(body) in (list, dict, bool, float, int) else None
    else:
        require(type(outcome) is dict and type(outcome["version"]) is int and outcome["version"] == 1)
        require(type(outcome["status"]) is type(status) and outcome["status"] == status)
        record.response_class = outcome["body_class"]
        require(record.response_class in ("json", "text", "empty", None))
        require((response is None) == (record.response_class is None), "missing response class")
        kind = outcome["kind"]
        if kind == "response":
            require(not primary and outcome["exc_type"] is None and outcome["signature"] is None)
        else:
            require(kind in ("raise", "http5xx"), "unsupported primary failure", "UNSUPPORTED_FAILURE_MODE")
            require(re.fullmatch("[0-9a-f]{12}", outcome["signature"])
                    and re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]{0,127}", outcome["exc_type"])
                    and (kind == "http5xx") == (outcome["exc_type"] == "HTTP5xx"))
            if primary:
                require(primary.signature == outcome["signature"] and primary.exc_type == outcome["exc_type"])
            else:
                failure = FailureInfo(req=record.req, signature=outcome["signature"],
                                      exc_type=outcome["exc_type"], status_code=status if kind == "http5xx" else 500)
    request = validate_trigger(record, failure, primary=primary is not None)
    return Step(record, request, response, failure)


def _load(path, interval):
    folder, files = _members(path)
    manifest = _json(files["manifest.json"])
    report = _json(files["capture-report.json"])
    raw_failure = _json(files["failure.json"])
    require({"signature", "req", "frames", "status_code", "exc_type", "secondary_failures"}
            <= raw_failure.keys(), "missing failure metadata")
    require(re.fullmatch(r"1\.\d+", manifest["schema_version"]), "unsupported schema", "UNSUPPORTED_SCHEMA")
    require(manifest["incident_id"] == folder)
    require(isinstance(manifest["app"]["version"], str) and isinstance(manifest["sdk_version"], str)
            and isinstance(manifest["config"], dict) and isinstance(manifest["capabilities"], list))
    raw = files["events.jsonl"]
    require(hashlib.sha256(raw).hexdigest() == manifest["events_sha256"],
            "events checksum mismatch", "CHECKSUM_MISMATCH")
    ids, trigger = manifest["requests"], manifest["trigger_req"]
    require(type(ids) is list and all(re.fullmatch(r"r-[0-9]{1,20}", req) for req in ids)
            and len(ids) == len(set(ids)) and trigger in ids)
    index = ids.index(trigger)
    require(not interval or len(ids) <= MAX_INTERVAL_REQUESTS, "interval request limit")
    failure = FailureInfo.model_validate(raw_failure, strict=True)
    require(re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]{0,127}", failure.exc_type))
    require(failure.req == trigger and re.fullmatch("[0-9a-f]{12}", failure.signature))
    id_set = set(ids)
    require(type(raw_failure["secondary_failures"]) is list)
    for item in raw_failure["secondary_failures"]:
        require(item["req"] in id_set)
    for frame in failure.frames:
        require(isinstance(frame["file"], str) and isinstance(frame["func"], str)
                and type(frame["lineno"]) is int)
        if "app" in frame:
            require(type(frame["app"]) is bool)
        if "code_sha256" in frame:
            require(re.fullmatch("[0-9a-f]{64}", frame["code_sha256"]) and type(frame.get("offset")) is int)
    timings = report["timings"]
    require([t["req"] for t in timings] == ids)
    phases = ["pre"]*index + ["incident"] + ["post"]*(len(ids)-index-1)
    require([t["phase"] for t in timings] == phases)
    for timing in timings:
        require(all(type(timing[key]) is int for key in ("started_ns", "ended_ns")))
    for phase in ("pre", "incident", "post"):
        require(type(report[phase]["retained"]) is int and report[phase]["retained"] == phases.count(phase))
    expected_phase = dict(zip(ids, phases))
    flags = {k: report[k] for k in ("faithful", "repro_inputs_complete", "interval_complete")}
    require(all(type(v) is bool for v in flags.values()))
    scope = dict(**flags, skipped_pre=ids[:index], skipped_post=ids[index+1:], unsupported_skipped=0,
                 skipped_pre_count=index, skipped_post_count=len(ids)-index-1)
    grouped = {req: [] for req in (ids if interval else [trigger])}
    seen, ords = [], Counter()
    stream = io.BytesIO(raw)
    count = 0
    incomplete = False
    while line := stream.readline(MAX_LINE+1):
        require(len(line) <= MAX_LINE and count < MAX_EVENTS, "event limit")
        data = _json(line)
        require(set(Event.model_fields) <= data.keys(), "missing event fields")
        event = Event.model_validate(data, strict=True)
        require(event.seq == count and event.phase == expected_phase[event.req], "invalid sequence or phase")
        count += 1
        if not seen or seen[-1] != event.req:
            seen.append(event.req)
        key = (event.req, event.kind)
        require(event.ord >= ords[key] and (not flags["faithful"] or event.ord == ords[key]), "invalid ordinal")
        ords[key] = event.ord + 1
        if event.incomplete:
            incomplete = True
        else:
            require(event.fp == compute_fp(event.kind, event.op, event.args), "invalid event fingerprint")
        if event.req in grouped:
            grouped[event.req].append(event)
        elif event.op not in OPERATIONS[event.kind]:
            scope["unsupported_skipped"] += 1
    require(seen == ids, "request ordering mismatch")
    if interval:
        scope.update(skipped_pre=[], skipped_post=[], skipped_pre_count=0, skipped_post_count=0)
    scope["selected"] = list(grouped)
    steps = []
    try:
        # A recorder started recently may have less history than requested.
        # Keep the partial coverage flags and still reject any known losses.
        actual, requested = report["actual_pre_s"], report["requested_pre_s"]
        require(_number(actual) and _number(requested) and actual >= 0 and requested >= 0)
        short = actual < requested and flags["repro_inputs_complete"] and not (
            flags["interval_complete"] or flags["faithful"])
        if short:
            scope.update(history_short=True)
        require((all(flags.values()) or short) and not incomplete and report["essential_redaction"] == []
                and report["pre_loss"] == {} and report["post_loss"] == {}
                and report["stop_reason"] == "deadline"
                and all(report[p]["known_discarded"] == 0 and report[p]["uncertain"] is False
                        for p in ("pre", "incident", "post"))
                and all(report[group][key] == 0 for group in ("observed", "retained")
                        for key in ("dropped_events", "truncated_events"))
                and all(_number(report["actual_"+phase+"_s"]) and _number(report["requested_"+phase+"_s"])
                        and report["actual_"+phase+"_s"] + 1e-6 >= report["requested_"+phase+"_s"] >= 0
                        for phase in (("post",) if short else ("pre", "post")))
                and all(type(report[k]) is int and report[k] == 0 for k in
                        ("dropped_events", "truncated_events", "trimmed_pre", "trimmed_post")),
                "missing or incomplete interval data", "UNFAITHFUL_CAPTURE")
        previous = None
        for t in timings:
            req = t["req"]
            if req not in grouped:
                continue
            scope["checking"] = req
            record = RequestRecord(req=req, phase=t["phase"], started_ns=t["started_ns"],
                                   ended_ns=t["ended_ns"], events=grouped[req])
            if interval:
                start, end = t["start_s"], t["completion_s"]
                require(_number(start) and _number(end) and start <= end, "invalid monotonic timing")
                require(previous is None or start >= previous, "concurrent execution unsupported",
                        "OVERLAPPING_REQUESTS")
                previous = end
                steps.append(_interval_step(record, t, failure if req == trigger else None))
            else:
                steps.append(Step(record, validate_trigger(record, failure), None, failure))
        scope.pop("checking")
        if interval:
            for step in steps:
                if step.failure and step.record.phase == "post" and step.failure.signature != failure.signature:
                    require(any(item["req"] == step.record.req
                                and item["signature"] == step.failure.signature
                                and item["exc_type"] == step.failure.exc_type
                                for item in raw_failure["secondary_failures"])
                            or raw_failure.get("omitted_secondary_details", 0) > 0,
                            "inconsistent secondary failure metadata")
            repeats = sum(s.record.phase == "post" and s.failure is not None
                          and s.failure.signature == failure.signature for s in steps)
            require(type(raw_failure["repeat_count"]) is int and raw_failure["repeat_count"] == repeats,
                    "inconsistent repeat metadata")
    except InvalidPackage as exc:
        exc.coverage = scope
        raise
    repeats = raw_failure.get("repeat_count", 0)
    require(type(repeats) is int and repeats >= 0)
    return Package(steps[index if interval else 0].record, failure, scope, steps,
                   folder, manifest["events_sha256"], manifest.get("created_at", ""), repeats)


def load_package(path, *, scope="trigger"):
    if scope not in ("trigger", "interval"):
        raise ValueError("scope must be trigger or interval")
    try:
        return _load(path, scope == "interval")
    except InvalidPackage:
        raise
    except (OSError, EOFError, tarfile.TarError, zlib.error, ValueError, KeyError,
            IndexError, TypeError, AttributeError, OverflowError, RecursionError) as exc:
        raise InvalidPackage("unreadable archive or invalid field") from exc
