"""Capture-only transformations. Never infer trust from a value's spelling."""

from __future__ import annotations

import hashlib
import hmac
import math
import os
import re
from typing import Any, Iterable, Sequence
from urllib.parse import urlsplit

from speedthinking.config import STConfig
from speedthinking.context import get_session

_PSEUDO_KEY = os.urandom(32)
_DEFAULTS = STConfig()
DROP_FIELDS = frozenset({"password", "card_number", "cvv", "authorization", "token", "secret", "access_token"})
HTTP_IN_KEEP_FIELDS = frozenset({"sku", "qty", "coupon"})
HTTP_OUT_REQ_KEEP_FIELDS = HTTP_IN_KEEP_FIELDS
HTTP_OUT_RESP_KEEP_FIELDS = frozenset({"eta_days", "fee"})
HTTP_RESP_KEEP_FIELDS = HTTP_IN_KEEP_FIELDS | HTTP_OUT_RESP_KEEP_FIELDS | {
    "total", "pct", "stock", "price", "version", "order_id", "eta_iso", "error"
}


def _config() -> STConfig:
    session = get_session()
    return session.config if session else _DEFAULTS


def count(rule: str) -> None:
    session = get_session()
    if session:
        session.count_rule(rule)


def lose(path: str | None = None) -> None:
    session = get_session()
    if session:
        session.lose(path)


def _hmac16(value: str) -> str:
    return hmac.new(_PSEUDO_KEY, value.encode("utf-8"), hashlib.sha256).hexdigest()[:16]


def pseudo_email(value: str) -> str:
    return f"user_{_hmac16(value.lower())}@example.test"


def pseudo_id(value: str) -> str:
    return f"id_{_hmac16(value)}"


def identity(value: Any, path: str, *, email: bool = False) -> str | None:
    session = get_session()
    if not ((type(value) is str and value) or (not email and type(value) is int)):
        count("drop")
        lose(path)
        return None
    if session:
        usage = next((use for method, route, field, use in session.config.identity_uses
                      if (method, route) == session.route and field == path), None)
        if usage not in ("equality", "irrelevant"):
            lose(path)
    count("pseudo_email" if email else "pseudo_id")
    return pseudo_email(value) if email else pseudo_id(str(value))


def mask_shape(value: str) -> str:
    """Lossy and idempotent. Non-ASCII characters collapse to '?'."""
    return "".join("0" if "0" <= ch <= "9" else "x" if "a" <= ch <= "z"
                   else "X" if "A" <= ch <= "Z" else ch if ch.isascii() else "?" for ch in value)


def mask_digits(value: int | float) -> int | float:
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return (-1 if value < 0 else 1) * int("9" * min(18, len(str(abs(value)))))
    if not math.isfinite(value) or "e" in str(value):
        return math.copysign(9.9, value)
    return float(re.sub(r"[0-9]", "9", str(value)))


def safe_path(path: str) -> str:
    if path in _config().public_paths or any(path == "/products/" + sku for sku in _config().public_skus):
        return path
    count("drop")
    lose("request.path")
    return "/_redacted"


def strip_url(url: str, *, replay: bool = False) -> str:
    parsed = urlsplit(url)
    host = parsed.hostname or ""
    if ":" in host:
        host = f"[{host}]"
    if parsed.port is not None:
        host += f":{parsed.port}"
    path = parsed.path
    if not replay:
        if parsed.username or parsed.password or parsed.query or parsed.fragment:
            count("strip_url")
        if path != "/quote":
            path = "/_redacted"
            count("drop")
            lose("http_out.request.path")
    return f"{parsed.scheme}://{host}{path}"


def filter_headers(raw_headers: Iterable[tuple[bytes | str, bytes | str]]) -> tuple[dict[str, str], bool]:
    kept = {}
    had_auth = False
    for raw_k, raw_v in raw_headers:
        key = (raw_k.decode("latin-1") if isinstance(raw_k, bytes) else raw_k).lower()
        value = raw_v.decode("latin-1") if isinstance(raw_v, bytes) else raw_v
        had_auth |= key == "authorization"
        if (key in ("accept", "content-type") and value.lower() in {
                "application/json", "application/json; charset=utf-8", "text/plain", "*/*"
        }) or (key == "content-length" and re.fullmatch("[0-9]{1,8}", value)):
            kept[key] = value
        else:
            count("drop")
    return kept, had_auth


def _number(value: Any) -> bool:
    return type(value) in (int, float) and math.isfinite(value)


def _allowed(key: str, value: Any) -> bool:
    if key == "sku":
        return type(value) is str and value in _config().public_skus
    if key in ("coupon", "code"):
        return type(value) is str and value in _config().public_coupons
    if key == "role":
        return type(value) is str and value in ("customer", "admin")
    if key == "scope":
        return type(value) is str and value == "shop"
    if key == "order_id":
        return type(value) is str and bool(re.fullmatch("ord-[a-f0-9]{8}", value))
    if key == "eta_iso":
        return type(value) is str and bool(re.fullmatch(r"[0-9T:.+-]{19,35}", value))
    if key == "error":
        return type(value) is str and value in ("delivery_unavailable", "out_of_stock")
    if key in ("qty", "delta", "stock", "version"):
        return type(value) is int
    return _number(value)


def _drop(path: str | None = None) -> None:
    count("drop")
    lose(path)


def redact_data(data: Any, *, keep_fields: frozenset[str] = HTTP_IN_KEEP_FIELDS,
                scope: str = "request.body") -> Any:
    """Apply scalar rules only at their registered level. Never retain an entire object by key."""
    session = get_session()
    adjustment = session and session.route == ("POST", "/admin/inventory/adjust")
    required: dict[str, bool] = {}
    if session:
        required = {key: nullable for method, route, boundary, key, nullable in session.config.essential_fields
                    if (method, route) == session.route and boundary == scope}
    if adjustment and scope in ("request.body", "response.body"):
        keep_fields = keep_fields | {"delta"}
        if scope == "request.body":
            required["delta"] = False
    if scope == "http_out.quote.response":
        required["eta_days"] = True
    for key, nullable in required.items():
        if type(data) is not dict or key not in data:
            lose(f"{scope}.{key}")
        elif data[key] is None:
            if not nullable or key.lower() in DROP_FIELDS:
                lose(f"{scope}.{key}")
        elif key not in keep_fields and key.lower() not in {"user_id", "customer_id", "email"}:
            # Default masking and secret removal cannot preserve an exact value.
            lose(f"{scope}.{key}")

    def visit(value: Any, depth: int) -> Any:
        if type(value) is dict:
            clean = {}
            for key, item in value.items():
                if type(key) is not str or not re.fullmatch("[a-zA-Z_][a-zA-Z0-9_]{0,63}", key):
                    _drop()
                    continue
                name = key.lower()
                if name in DROP_FIELDS:
                    count("drop")
                elif depth == 0 and item is None and required.get(key):
                    clean[key] = None
                elif name in {"user_id", "customer_id", "email"}:
                    path = f"{scope}.{name}" if depth == 0 else f"{scope}.nested.{name}"
                    transformed = identity(item, path, email=name == "email")
                    if transformed is not None:
                        clean[key] = transformed
                elif depth == 0 and key in keep_fields:
                    if (item is None and key in ("eta_days", "coupon")) or _allowed(key, item):
                        clean[key] = item
                    else:
                        _drop(f"{scope}.{key}")
                else:
                    clean[key] = visit(item, depth + 1)
            return clean
        if type(value) is list:
            return [visit(v, depth + 1) for v in value]
        if value is None or type(value) is bool:
            return value
        if type(value) is str:
            count("mask_shape")
            return mask_shape(value)
        if type(value) in (int, float):
            count("mask_digits")
            return mask_digits(value)
        _drop()
        return None

    return visit(data, 0)


def redact_claims(claims: dict[str, Any]) -> dict[str, Any]:
    clean = {"sub": identity(claims.get("sub"), "auth.verify.claims.sub")}
    for key in ("role", "scope"):
        if key in claims:
            if _allowed(key, claims[key]):
                clean[key] = claims[key]
            else:
                _drop(f"auth.verify.claims.{key}")
    return clean


# A statement explicitly names its table, parameter fields and projected columns.
DB_COLUMNS = {
    "products": {"stock": "keep", "price": "keep", "version": "keep", "sku": "keep"},
    "coupons": {"code": "keep", "pct": "keep", "expires_at": "keep"},
    "users": {"id": "pseudo_id", "email": "pseudo_email", "name": "mask_shape", "role": "keep"},
    "orders": {"id": "pseudo_id", "user_id": "pseudo_id", "sku": "keep", "qty": "keep",
               "total": "keep", "created_at": "keep"},
}
SQL_ALLOWLIST = {
    "select stock from products where sku = ?": ("products", ("sku",), ("stock",)),
    "select stock, price, version from products where sku = ?":
        ("products", ("sku",), ("stock", "price", "version")),
    "update products set stock = stock - ? where sku = ? and stock >= ?":
        ("products", ("qty", "sku", "qty"), ()),
    "update products set stock = stock + ? where sku = ?": ("products", ("delta", "sku"), ()),
    "select code, pct, expires_at from coupons where code = ?":
        ("coupons", ("code",), ("code", "pct", "expires_at")),
    "insert into orders (id, user_id, sku, qty, total, created_at) values (?, ?, ?, ?, ?, ?)":
        ("orders", ("id", "user_id", "sku", "qty", "total", "created_at"), ()),
    "select id, email, name, role from users where email = ?":
        ("users", ("email",), ("id", "email", "name", "role")),
    "select id, email, name, role from users where id = ?":
        ("users", ("id",), ("id", "email", "name", "role")),
}


def normalize_sql(sql: str) -> str:
    return " ".join(sql.strip().lower().split())


def _sql_value(table: str, field: str, value: Any, op: str) -> Any:
    path = f"db.{op}.{table}.{field}"
    rule = DB_COLUMNS[table].get(field, "keep")
    if path == "db.execute.orders.id" and _config().demo_generated_order_ids:
        session = get_session()
        if (session and session.route == ("POST", "/orders/checkout")
                and isinstance(value, str) and re.fullmatch("ord-[0-9a-f]{8}", value)
                and any(e.kind == "rand" and e.op == "hex" and e.args == {"nbytes": 4}
                        and not e.incomplete and e.result == {"value": value[4:]}
                        for e in session.events)):
            return value
    if rule in ("pseudo_id", "pseudo_email"):
        return identity(value, path, email=rule == "pseudo_email")
    if rule == "mask_shape" and type(value) is str:
        count(rule)
        lose(path)
        return mask_shape(value)
    if rule == "keep" and _allowed(field, value):
        return value
    _drop(path)
    return None


def redact_sql_call(sql: str, params: Sequence[Any]) -> tuple[dict[str, Any], bool]:
    norm = normalize_sql(sql)
    entry = SQL_ALLOWLIST.get(norm)
    if entry is None or len(params) != len(entry[1]):
        count("drop")
        return {"sql": "<unregistered>", "params_excluded": True}, True
    table, fields, columns = entry
    op = "query.params" if columns else "execute"
    values = [_sql_value(table, field, v, op) for field, v in zip(fields, params)]
    return {"sql": norm, "params": values}, None in values


def redact_sql_rows(sql: str, rows: list[dict[str, Any]]) -> tuple[dict[str, Any], bool]:
    entry = SQL_ALLOWLIST.get(normalize_sql(sql))
    if not entry:
        count("drop")
        return {"rows_excluded": True}, True
    table, _, columns = entry
    output = []
    incomplete = False
    for row in rows:
        clean = {}
        for field in columns:
            if field not in row:
                lose(f"db.query.{table}.{field}")
                incomplete = True
                continue
            clean[field] = _sql_value(table, field, row[field], "query")
            incomplete |= clean[field] is None
        if len(clean) != len(row):
            count("drop")
            incomplete = True
        output.append(clean)
    return {"rows": output, "rowcount": len(output)}, incomplete


def is_cache_key_allowed(key: str) -> bool:
    return type(key) is str and key.startswith("stock:") and key[6:] in _config().public_skus


def redact_cache_key(key: str) -> tuple[str, bool]:
    if is_cache_key_allowed(key):
        return key, False
    count("drop")
    return "<redacted>", True


def redact_cache_value(key: str, value: Any) -> tuple[Any, bool]:
    if not is_cache_key_allowed(key):
        if type(value) is str:
            count("mask_shape")
            return mask_shape(value), True
        count("drop")
        return None, True
    if value is None or type(value) is int:
        return value, False
    clean = redact_data(value, keep_fields=HTTP_RESP_KEEP_FIELDS, scope="cache.value")
    return clean, type(value) is not dict
