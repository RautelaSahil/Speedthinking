"""Minimal M0 redaction policy engine (idempotent, pre-buffer)."""

from __future__ import annotations

import hashlib
import hmac
import os
import re
from typing import Any, Iterable
from urllib.parse import urlsplit

_PSEUDO_KEY = os.urandom(32)
_PSEUDO_RE = re.compile(r"^(user|id)_[0-9a-f]{16}(@example\.test)?$")

HEADERS_ALLOW = frozenset({"content-type", "accept", "content-length", "x-request-id"})
DROP_FIELDS = frozenset({"password", "card_number", "cvv", "authorization"})
KEEP_FIELDS = frozenset({"sku", "qty", "coupon", "eta_days", "fee"})
HTTP_RESULT_KEEP_FIELDS = frozenset({"eta_days", "fee"})


def _hmac16(value: str) -> str:
    return hmac.new(_PSEUDO_KEY, value.encode("utf-8"), hashlib.sha256).hexdigest()[:16]


def pseudo_email(value: str) -> str:
    """Return a deterministic pseudonym email, idempotent on already-fake values."""
    if _PSEUDO_RE.match(value):
        return value
    return f"user_{_hmac16(value.lower())}@example.test"


def pseudo_id(value: str) -> str:
    """Return a deterministic pseudonym ID, idempotent on already-fake values."""
    if _PSEUDO_RE.match(value):
        return value
    return f"id_{_hmac16(value)}"


def mask_shape(value: str) -> str:
    """Idempotently mask strings while preserving ASCII character class shape."""
    if _PSEUDO_RE.match(value):
        return value
    out: list[str] = []
    for ch in value:
        if "0" <= ch <= "9":
            out.append("0")
        elif "a" <= ch <= "z":
            out.append("x")
        elif "A" <= ch <= "Z":
            out.append("X")
        elif ord(ch) < 128:
            out.append(ch)
        else:
            out.append("?")
    return "".join(out)


def mask_digits(value: int | float) -> int | float:
    """Idempotently mask numeric values preserving sign and digit count."""
    if isinstance(value, bool):
        return value
    sign = -1 if value < 0 else 1
    if isinstance(value, int):
        digits = len(str(abs(value)))
        masked = int("9" * digits) if digits > 0 else 0
        return sign * masked
    parts = str(abs(value)).split(".", 1)
    int_len = len(parts[0])
    frac_len = len(parts[1]) if len(parts) > 1 else 0
    int_part = "9" * max(1, int_len)
    frac_part = ("." + ("9" * frac_len)) if frac_len > 0 else ""
    return sign * float(f"{int_part}{frac_part}")


def strip_url(url: str) -> str:
    """Keep only scheme, host[:port], and path (strip userinfo, query, fragment)."""
    parsed = urlsplit(url)
    host = parsed.hostname or ""
    if parsed.port is not None:
        netloc = f"{host}:{parsed.port}"
    else:
        netloc = host
    return f"{parsed.scheme}://{netloc}{parsed.path}"


def filter_headers(raw_headers: Iterable[tuple[bytes | str, bytes | str]]) -> tuple[dict[str, str], bool]:
    """Allowlist inbound/outbound headers and detect whether Authorization was present."""
    kept: dict[str, str] = {}
    had_auth = False
    for raw_k, raw_v in raw_headers:
        k = raw_k.decode("latin-1") if isinstance(raw_k, bytes) else raw_k
        v = raw_v.decode("latin-1") if isinstance(raw_v, bytes) else raw_v
        k_lower = k.lower()
        if k_lower == "authorization":
            had_auth = True
        if k_lower in HEADERS_ALLOW:
            kept[k_lower] = v
    return kept, had_auth


def redact_data(
    data: Any,
    *,
    keep_fields: frozenset[str] = KEEP_FIELDS,
    key: str | None = None,
) -> Any:
    """Recursively redact a JSON-like payload according to field rules."""
    if isinstance(data, dict):
        out: dict[str, Any] = {}
        for k, v in data.items():
            k_lower = str(k).lower()
            if k_lower in DROP_FIELDS:
                continue
            out[k] = redact_data(v, keep_fields=keep_fields, key=k_lower)
        return out
    if isinstance(data, list):
        return [redact_data(item, keep_fields=keep_fields, key=key) for item in data]
    if data is None or isinstance(data, bool):
        return data
    if key == "email" and isinstance(data, str):
        return pseudo_email(data)
    if key in {"user_id", "customer_id"} and isinstance(data, str):
        return pseudo_id(data)
    if key in keep_fields:
        return data
    if isinstance(data, str):
        return mask_shape(data)
    if isinstance(data, (int, float)):
        return mask_digits(data)
    return mask_shape(str(data))
