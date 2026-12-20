"""Speedthinking regional API. Only this directory is packaged for Lambda."""
import hashlib
import hmac
import json
import os
import re
import secrets
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from functools import lru_cache

MAX = 5 * 1024 * 1024
ID = r"ST-[0-9a-f]{8}"
MARKER = rf"published/[0-9]{{16}}/{ID}[.]json"
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


class Reject(Exception):
    def __init__(self, status=400):
        self.status = status


def check(ok, status=400):
    if not ok:
        raise Reject(status)


def encode(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("ascii")


def summary(item):
    check(isinstance(item, dict) and set(item) == {
        "incident", "digest", "size", "created", "exception", "signature", "repeats", "route"})
    for field, pattern in (("incident", ID), ("digest", "[a-f0-9]{64}"),
                           ("signature", "[a-f0-9]{12}"), ("exception", "[A-Za-z_][A-Za-z0-9_.]{0,127}"),
                           ("route", r"/[a-zA-Z0-9_/{}/.-]{0,180}"), ("created", "[0-9T:+.Z-]{19,35}")):
        check(isinstance(item[field], str) and re.fullmatch(pattern, item[field]))
    check(type(item["size"]) is int and item["size"] > 0)
    check(item["size"] <= MAX, 413)
    check(type(item["repeats"]) is int and 0 <= item["repeats"] < 1000000)
    stamp = datetime.fromisoformat(item["created"].replace("Z", "+00:00"))
    check(stamp.tzinfo is not None)
    utc = stamp.astimezone(timezone.utc)
    check(EPOCH <= utc and utc.year < 2286)
    return dict(item, created=utc.isoformat(timespec="microseconds"))


def marker(row):
    delta = datetime.fromisoformat(row["created"]) - EPOCH
    micros = (delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds
    return f'published/{9_999_999_999_999_999 - micros:016d}/{row["incident"]}.json'


def archive(incident):
    return f"incidents/{incident}.tar.gz"


def mac(payload):
    return hmac.new(bytes.fromhex(os.environ["TICKET_SECRET"]), encode(payload), "sha256").hexdigest()


@lru_cache(maxsize=1)
def client():
    import boto3
    from boto3.session import Config

    return boto3.client("s3", region_name="ap-south-1", config=Config(
        signature_version="s3v4", s3={"addressing_style": "virtual"}, connect_timeout=1,
        read_timeout=3, retries={"total_max_attempts": 1}))


def code(exc):
    return getattr(exc, "response", {}).get("Error", {}).get("Code")


def register(s3, bucket, body):
    row = summary(body)
    key = "uploads/" + secrets.token_hex(24)
    payload = dict(v=1, key=key, row=row, exp=int(time.time()) + 300)
    post = s3.generate_presigned_post(Bucket=bucket, Key=key, ExpiresIn=300,
                                     Conditions=[["content-length-range", 1, MAX]])
    return dict(ticket=dict(payload=payload, mac=mac(payload)), **post)


def read(s3, bucket, key, limit):
    try:
        stream = s3.get_object(Bucket=bucket, Key=key, Range=f"bytes=0-{limit}")["Body"]
    except Exception as exc:
        if code(exc) == "InvalidRange":
            raise Reject(400) from None
        raise
    try:
        data = stream.read(limit + 1)
        check(data)
        check(len(data) <= limit, 413)
        return data
    finally:
        stream.close()


def put_once(s3, bucket, key, data, metadata, context):
    """Return False when a winner must be reconciled. Never issue an unconditional PUT."""
    for attempt in range(3):
        try:
            s3.put_object(Bucket=bucket, Key=key, Body=data, Metadata=metadata, IfNoneMatch="*")
            return True
        except Exception as exc:
            error = code(exc)
            if error in ("PreconditionFailed", "412"):
                return False
            if error != "ConditionalRequestConflict":
                raise
            if attempt == 2 or (context and context.get_remaining_time_in_millis() < 1500):
                raise Reject(503) from None
            time.sleep((10 + secrets.randbelow(40)) * (attempt + 1) / 1000)


def canonical(s3, bucket, incident):
    head = s3.head_object(Bucket=bucket, Key=archive(incident))
    row = summary(json.loads(head["Metadata"]["summary"]))
    check(row["incident"] == incident and head["ContentLength"] == row["size"], 409)
    return row


def complete(s3, bucket, incident, ticket, context):
    payload = ticket["payload"]
    check(isinstance(ticket["mac"], str) and hmac.compare_digest(mac(payload), ticket["mac"]), 403)
    check(payload["v"] == 1 and payload["exp"] > time.time(), 403)
    row = summary(payload["row"])
    check(row["incident"] == incident and re.fullmatch("uploads/[0-9a-f]{48}", payload["key"]))
    data = read(s3, bucket, payload["key"], MAX)
    check(len(data) == row["size"] and hashlib.sha256(data).hexdigest() == row["digest"])
    meta = {"summary": encode(row).decode("ascii")}
    if not put_once(s3, bucket, archive(incident), data, meta, context):
        winner = canonical(s3, bucket, incident)
        check((winner["digest"], winner["size"]) == (row["digest"], row["size"]), 409)
        row = winner
    key = marker(row)
    encoded = encode(row)
    if not put_once(s3, bucket, key, encoded, {}, context):
        check(read(s3, bucket, key, 2048) == encoded, 409)
    return dict(incident=incident, digest=row["digest"], size=row["size"])


def detail(s3, bucket, incident):
    row = canonical(s3, bucket, incident)
    check(read(s3, bucket, marker(row), 2048) == encode(row), 409)
    url = s3.generate_presigned_url("get_object", Params=dict(Bucket=bucket, Key=archive(incident)),
                                    ExpiresIn=300)
    return dict(**row, url=url)


@lru_cache(maxsize=256)
def listed(bucket, key, etag, period):
    # ETag identifies the marker. Recheck archive existence periodically for lifecycle expiry.
    s3 = client()
    try:
        row = summary(json.loads(read(s3, bucket, key, 2048)))
        if marker(row) == key and canonical(s3, bucket, row["incident"]) == row:
            return dict(row, status="Ready")
    except (Reject, ValueError, KeyError, TypeError, OverflowError):
        return None
    except Exception as exc:
        # A missing archive may be concealed by prefix-restricted ListBucket.
        # Do not authorize replay or hide other verified entries in that case.
        if code(exc) in ("403", "AccessDenied"):
            return "unverified"
        if code(exc) not in ("404", "NoSuchKey", "NotFound"):
            raise
    return None


def inbox(s3, bucket, query):
    limit = int(query.get("limit", 30))
    cursor = query.get("cursor")
    signature = query.get("signature")
    check(1 <= limit <= 100)
    check(signature is None or re.fullmatch("[0-9a-f]{12}", signature))
    args = dict(Bucket=bucket, Prefix="published/", MaxKeys=min(30, limit))
    if cursor is not None:
        check(re.fullmatch(MARKER, cursor))
        args["StartAfter"] = cursor
    response = s3.list_objects_v2(**args)
    entries = response.get("Contents", [])
    period = int(time.time()) // 60

    def lookup(entry):
        if re.fullmatch(MARKER, entry["Key"]):
            return listed(bucket, entry["Key"], entry["ETag"], period)

    with ThreadPoolExecutor(max_workers=6) as pool:
        rows = list(pool.map(lookup, entries))
        items = [row for row in rows if isinstance(row, dict)
                 and (not signature or row["signature"] == signature)]
    next_key = entries[-1]["Key"] if entries and response.get("IsTruncated") else None
    return dict(items=items, cursor=next_key, unverified=rows.count("unverified"))


def dispatch(event, context):
    headers = event.get("headers") or {}
    key = headers.get("x-api-key", "")
    check(key and hmac.compare_digest(hashlib.sha256(key.encode()).hexdigest(),
                                     os.environ["API_KEY_SHA256"]), 401)
    route = event["routeKey"]
    s3, bucket = client(), os.environ["BUCKET"]
    if route == "GET /incidents":
        return inbox(s3, bucket, event.get("queryStringParameters") or {})
    if route.startswith("POST "):
        raw = event.get("body") or ""
        check(not event.get("isBase64Encoded") and len(raw) <= 4096)
        body = json.loads(raw)
        if route == "POST /incidents":
            return register(s3, bucket, body)
    incident = event["pathParameters"]["id"]
    check(re.fullmatch(ID, incident))
    if route == "POST /incidents/{id}/complete":
        return complete(s3, bucket, incident, body, context)
    if route == "GET /incidents/{id}":
        return detail(s3, bucket, incident)
    raise Reject(404)


def handler(event, context):
    status = 200
    try:
        result = dispatch(event, context)
    except Reject as exc:
        status = exc.status
    except (ValueError, TypeError, KeyError, OverflowError, RecursionError):
        status = 400
    except Exception as exc:
        status = 404 if code(exc) in ("NoSuchKey", "404", "NotFound") else 503
    if status != 200:
        result = {"error": status}
    return {"statusCode": status, "headers": {"content-type": "application/json", "cache-control": "no-store"},
            "body": encode(result).decode("ascii")}
