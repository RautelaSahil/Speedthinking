"""AWS incident protocol. The host needs no AWS credentials or boto3."""
from __future__ import annotations

import copy
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
import threading
import time
from datetime import datetime, timezone

import httpx

from .package import MAX_COMPRESSED, InvalidPackage, load_package
from .store import valid_id
from .activity import log

API = r"https://[a-z0-9]+\.execute-api\.ap-south-1\.amazonaws\.com"
S3 = r"https://[a-z0-9-]+\.s3[.-]ap-south-1\.amazonaws\.com/[^#\s]*"


class CloudError(OSError):
    def __init__(self, message, retry=False, expired=False):
        super().__init__(message)
        self.retry = retry
        self.expired = expired
        self.reason = {
            "Check ST_API_URL and ST_API_KEY": "configuration",
            "AWS unreachable": "connection",
            "AWS timeout": "timeout",
            "Unauthorized": "api_auth",
            "S3 access denied": "s3_auth",
            "Incident conflict": "conflict",
            "AWS unavailable": "http_error",
        }.get(message, "invalid_response")


def require(ok):
    if not ok:
        raise CloudError("Invalid cloud response")


def summary(path, data):
    package = load_package(path)
    require(package.incident_id == path.name[:-7])
    created = datetime.fromisoformat(package.created_at.replace("Z", "+00:00"))
    require(created.tzinfo is not None)
    return dict(incident=package.incident_id, created=created.astimezone(timezone.utc).isoformat(timespec="microseconds"),
                digest=hashlib.sha256(data).hexdigest(), size=len(data),
                signature=package.failure.signature, exception=package.failure.exc_type,
                repeats=package.repeat_count, route=package.steps[0].request.args["path"])


def checked_row(row):
    require(isinstance(row, dict))
    try:
        valid_id(row["incident"])
        require(re.fullmatch("[a-f0-9]{64}", row["digest"]))
        require(type(row["size"]) is int and 0 < row["size"] <= MAX_COMPRESSED)
        require(re.fullmatch("[a-f0-9]{12}", row["signature"]))
        require(re.fullmatch("[A-Za-z_][A-Za-z0-9_.]{0,127}", row["exception"]))
        require(type(row["repeats"]) is int and row["repeats"] >= 0)
        require(isinstance(row["route"], str) and len(row["route"]) <= 181)
        require(datetime.fromisoformat(row["created"].replace("Z", "+00:00")).tzinfo)
    except (TypeError, KeyError, ValueError, AttributeError):
        raise CloudError("Invalid cloud summary") from None
    return {k: row[k] for k in ("incident", "digest", "size", "signature", "created",
                                "exception", "route", "repeats")}


class AwsStore:
    source = "Amazon S3"

    def __init__(self, root, *, transport=None):
        self.root = Path(root)
        self.base = os.getenv("ST_API_URL", "").rstrip("/")
        self._key = os.getenv("ST_API_KEY", "")
        self._transport = transport
        self._lock = threading.Lock()
        self._page = None
        self.synced = None
        self.status = "Checking"

    def _request(self, method, path, *, s3=False, limit=131072, deadline=None, **kwargs):
        if not re.fullmatch(API, self.base) or not re.fullmatch("[0-9a-f]{64}", self._key):
            raise CloudError("Check ST_API_URL and ST_API_KEY")
        headers = {"Accept-Encoding": "identity"}
        if s3:
            require(isinstance(path, str) and re.fullmatch(S3, path))
            url = path
        else:
            headers["x-api-key"] = self._key
            url = self.base + path
        if deadline is None:
            deadline = time.monotonic() + 15
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise CloudError("AWS timeout", retry=True)
        # Use the transport directly. No automatic redirects, cookies or HTTPX URL logging.
        transport = self._transport or httpx.HTTPTransport(trust_env=False)
        try:
            request = httpx.Request(method, url, headers=headers, **kwargs)
            request.extensions["timeout"] = httpx.Timeout(min(12, remaining), connect=min(3, remaining)).as_dict()
            response = transport.handle_request(request)
            try:
                status = response.status_code
                if not 200 <= status < 300:
                    log("http_failed", target="s3" if s3 else "api", status=status)
                if status in (401, 403):
                    raise CloudError("S3 access denied" if s3 else "Unauthorized", expired=s3 or status == 403)
                if status == 409:
                    raise CloudError("Incident conflict")
                if status == 404:
                    raise CloudError("Recording unavailable")
                if not 200 <= status < 300:
                    raise CloudError("AWS unavailable", retry=status in (408, 429) or status >= 500)
                require(response.headers.get("content-encoding", "identity") == "identity")
                data = bytearray()
                for chunk in response.iter_bytes():
                    require(len(data) + len(chunk) <= limit)
                    data.extend(chunk)
                    if time.monotonic() > deadline:
                        raise CloudError("AWS timeout", retry=True)
                if s3:
                    return bytes(data)
                value = json.loads(data)
                require(isinstance(value, dict))
                return value
            finally:
                response.close()
        except (httpx.HTTPError, httpx.InvalidURL):
            raise CloudError("AWS unreachable", retry=True) from None
        except (ValueError, RecursionError):
            raise CloudError("Invalid cloud response") from None
        finally:
            if self._transport is None:
                transport.close()

    def publish(self, path, deadline):
        log("checking_archive", incident=path.name[:-7])
        with path.open("rb") as stream:
            data = stream.read(MAX_COMPRESSED + 1)
        require(0 < len(data) <= MAX_COMPRESSED)
        row = summary(path, data)
        log("register", incident=row["incident"])
        form = self._request("POST", "/incidents", json=row, deadline=deadline)
        fields = form.get("fields")
        require(isinstance(fields, dict) and "file" not in fields and isinstance(form.get("ticket"), dict))
        log("s3_transfer", incident=row["incident"])
        self._request("POST", form.get("url"), s3=True, data=fields, deadline=deadline,
                      files={"file": (path.name, data, "application/gzip")})
        log("complete", incident=row["incident"])
        receipt = self._request("POST", "/incidents/" + row["incident"] + "/complete",
                                json=form["ticket"], deadline=deadline)
        log("checking_receipt", incident=row["incident"])
        require(all(receipt.get(k) == row[k] for k in ("incident", "size", "digest")))
        log("upload_confirmed", incident=row["incident"], digest=row["digest"])
        return row["digest"]

    def list_summaries(self, limit=30, cursor=None):
        if not 1 <= limit <= 100:
            raise ValueError("invalid limit")
        with self._lock:
            cache = self._page
            if not cursor and cache and cache[0] == limit and time.monotonic() < cache[1]:
                return copy.deepcopy(cache[2])
            params = {"limit": limit}
            if cursor:
                params["cursor"] = cursor
            try:
                page = self._request("GET", "/incidents", params=params)
                items, after = page.get("items"), page.get("cursor")
                require(isinstance(items, list) and len(items) <= limit)
                require(after is None or isinstance(after, str) and re.fullmatch(
                    r"published/[0-9]{16}/ST-[a-f0-9]{8}[.]json", after))
                result = dict(items=[dict(checked_row(x), status="Ready") for x in items],
                              cursor=after, degraded=bool(page.get("unverified")))
            except CloudError as exc:
                self.status = str(exc)
                self._page = None
                raise
            self.status = "Partial access" if result["degraded"] else "Connected"
            self.synced = datetime.now(timezone.utc).isoformat()
            if not cursor:
                self._page = (limit, time.monotonic() + 1.8, copy.deepcopy(result))
            return result

    def list_ids(self, limit=50):
        return [row["incident"] for row in self.rows(limit)]

    def rows(self, limit):
        cursor = None
        while limit > 0:
            page = self.list_summaries(min(limit, 30), cursor)
            yield from page["items"]
            limit -= len(page["items"])
            after = page["cursor"]
            if not after:
                return
            require(not cursor or after > cursor)
            cursor = after

    def fetch(self, incident, destination):
        route = "/incidents/" + valid_id(incident)
        expected = None
        for attempt in range(2):
            detail = self._request("GET", route)
            row = checked_row(detail)
            require(row["incident"] == incident and (expected is None or row == expected))
            expected = row
            try:
                data = self._request("GET", detail.get("url"), s3=True, limit=row["size"])
                break
            except CloudError as exc:
                if not exc.expired or attempt:
                    raise
        if len(data) != row["size"] or hashlib.sha256(data).hexdigest() != row["digest"]:
            raise InvalidPackage("archive digest mismatch")
        target = destination / (incident + ".tar.gz")
        with target.open("xb") as stream:
            stream.write(data)
        try:
            if summary(target, data) != row:
                raise InvalidPackage("archive metadata mismatch")
        except Exception:
            target.unlink(missing_ok=True)
            raise
        return target

    def inspect(self, incident, scope="trigger"):
        with tempfile.TemporaryDirectory() as folder:
            return load_package(self.fetch(incident, Path(folder)), scope=scope)


def select_store(root, *, local=False):
    from .store import LocalStore
    mode = os.getenv("ST_SINK", "local").lower()
    if local or mode == "local":
        return LocalStore(root)
    if mode == "aws":
        return AwsStore(root)
    raise CloudError("ST_SINK must be local or aws")
