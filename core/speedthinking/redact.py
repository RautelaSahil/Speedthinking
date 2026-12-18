"""Pre-buffer redaction and boundary-specific allowlist controls."""

from __future__ import annotations

import hashlib
import hmac
import os
import re
from typing import Any, Iterable, Sequence
from urllib.parse import urlsplit

_PSEUDO_KEY = os.urandom(32)
_PSEUDO_RE = re.compile(r"^(user|id)_[0-9a-f]{16}(@example\.test)?$")

HEADERS_ALLOW = frozenset({"content-type", "accept", "content-length", "x-request-id"})
DROP_FIELDS = frozenset({"password", "card_number", "cvv", "authorization", "token", "secret"})

HTTP_IN_KEEP_FIELDS = frozenset({"sku", "qty", "coupon"})
HTTP_OUT_REQ_KEEP_FIELDS = frozenset({"sku", "qty", "coupon"})
HTTP_OUT_RESP_KEEP_FIELDS = frozenset({"eta_days", "fee"})
HTTP_RESP_KEEP_FIELDS = frozenset(
    {"sku", "qty", "coupon", "eta_days", "fee", "total", "pct", "stock", "price", "version", "order_id", "eta_iso", "error"}
)

CACHE_KEEP_PREFIXES = ("stock:",)

# Registered SQL statements: normalized_sql -> (param_rules, column_rules)
SQL_ALLOWLIST: dict[str, tuple[list[str], dict[str, str]]] = {
    "select stock from products where sku = ?": (
        ["keep"],
        {"stock": "keep"},
    ),
    "select stock, price, version from products where sku = ?": (
        ["keep"],
        {"stock": "keep", "price": "keep", "version": "keep"},
    ),
    "update products set stock = stock - ? where sku = ? and stock >= ?": (
        ["keep", "keep", "keep"],
        {},
    ),
    "update products set stock = stock + ? where sku = ?": (
        ["keep", "keep"],
        {},
    ),
    "select code, pct, expires_at from coupons where code = ?": (
        ["keep"],
        {"code": "keep", "pct": "keep", "expires_at": "keep"},
    ),
    "insert into orders (id, user_id, sku, qty, total, created_at) values (?, ?, ?, ?, ?, ?)": (
        ["pseudo_id", "pseudo_id", "keep", "keep", "keep", "keep"],
        {},
    ),
    "select id, email, name, role from users where email = ?": (
        ["pseudo_email"],
        {"id": "pseudo_id", "email": "pseudo_email", "name": "mask_shape", "role": "keep"},
    ),
    "select id, email, name, role from users where id = ?": (
        ["pseudo_id"],
        {"id": "pseudo_id", "email": "pseudo_email", "name": "mask_shape", "role": "keep"},
    ),
}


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


def _apply_rule(value: Any, rule: str) -> Any:
    if value is None or isinstance(value, bool):
        return value
    if rule == "keep":
        if isinstance(value, dict):
            return {k: _apply_rule(v, "keep") for k, v in value.items() if str(k).lower() not in DROP_FIELDS}
        if isinstance(value, list):
            return [_apply_rule(item, "keep") for item in value]
        return value
    if rule == "pseudo_email":
        return pseudo_email(str(value))
    if rule == "pseudo_id":
        return pseudo_id(str(value))
    if rule == "mask_digits" and isinstance(value, (int, float)):
        return mask_digits(value)
    if isinstance(value, str):
        return mask_shape(value)
    if isinstance(value, (int, float)):
        return mask_digits(value)
    return mask_shape(str(value))


def redact_data(
    data: Any,
    *,
    keep_fields: frozenset[str] = HTTP_IN_KEEP_FIELDS,
    key: str | None = None,
) -> Any:
    """Recursively redact and deep-copy a JSON-like payload according to field rules."""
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


def normalize_sql(sql: str) -> str:
    """Normalize SQL whitespace and case for allowlist lookup."""
    return " ".join(sql.strip().lower().split())


def redact_sql_call(sql: str, params: Sequence[Any]) -> tuple[dict[str, Any], bool]:
    """Redact registered SQL calls; exclude SQL and params for unregistered SQL."""
    norm = normalize_sql(sql)
    entry = SQL_ALLOWLIST.get(norm)
    if entry is None:
        return {"sql": "<unregistered>", "params_excluded": True}, True

    param_rules, _ = entry
    if len(params) != len(param_rules):
        return {"sql": norm, "params_excluded": True}, True

    redacted_params = [_apply_rule(val, rule) for val, rule in zip(params, param_rules)]
    return {"sql": norm, "params": redacted_params}, False


def redact_sql_rows(sql: str, rows: list[dict[str, Any]]) -> tuple[dict[str, Any], bool]:
    """Redact SQL query result rows using registered per-statement column allowlists."""
    norm = normalize_sql(sql)
    entry = SQL_ALLOWLIST.get(norm)
    if entry is None:
        return {"rows_excluded": True, "rowcount": len(rows)}, True

    _, col_rules = entry
    redacted_rows: list[dict[str, Any]] = []
    for row in rows:
        clean_row: dict[str, Any] = {}
        for col, val in row.items():
            col_lower = str(col).lower()
            if col_lower in DROP_FIELDS:
                continue
            rule = col_rules.get(col_lower, "mask_shape")
            clean_row[col] = _apply_rule(val, rule)
        redacted_rows.append(clean_row)
    return {"rows": redacted_rows, "rowcount": len(rows)}, False


def is_cache_key_allowed(key: str) -> bool:
    """Return True if cache key matches an explicit safe prefix."""
    return key.startswith(CACHE_KEEP_PREFIXES)


def redact_cache_key(key: str) -> tuple[str, bool]:
    """Keep allowlisted cache key prefixes; mask unlisted keys and flag incomplete."""
    if is_cache_key_allowed(key):
        return key, False
    return mask_shape(key), True


def redact_cache_value(key: str, value: Any) -> tuple[Any, bool]:
    """Snapshot and redact a cache value based on key allowlist."""
    if value is None:
        return None, False
    if is_cache_key_allowed(key):
        if isinstance(value, (int, float, bool)):
            return value, False
        if isinstance(value, str):
            return mask_shape(value), False
        return redact_data(value, keep_fields=HTTP_RESP_KEEP_FIELDS), False
    return redact_data(value, keep_fields=frozenset()), True
