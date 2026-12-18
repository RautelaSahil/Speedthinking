"""Configuration limits and environment defaults for Speedthinking."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Literal

STMode = Literal["off", "record", "replay"]


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _env_mode() -> STMode:
    raw = os.getenv("ST_MODE", "off").strip().lower()
    if raw in ("off", "record", "replay"):
        return raw  # type: ignore[return-value]
    return "off"


@dataclass(frozen=True)
class STConfig:
    """Immutable runtime limits and mode configuration."""

    mode: STMode = "off"
    max_body_bytes: int = 64 * 1024
    max_event_bytes: int = 16 * 1024
    staging_bytes: int = 256 * 1024
    max_inflight_recorded: int = 32
    memory_sink_records: int = 128
    memory_sink_bytes: int = 16 * 1024 * 1024
    # Exact, public values for the festival-shop demo. Unknown routes lose fidelity.
    public_paths: tuple[str, ...] = (
        "/", "/login", "/orders/checkout", "/admin/inventory/adjust", "/admin/cache/refresh",
    )
    public_skus: tuple[str, ...] = ("WINTER-BLANKET",)
    public_coupons: tuple[str, ...] = ("WINTER25",)
    # Additional required top-level JSON fields (method, route, scope, key, nullable).
    # Declaring a field essential never grants permission to keep its raw value.
    essential_fields: tuple[tuple[str, str, str, str, bool], ...] = ()
    # (method, route, boundary field, semantics). Unknown uses are incomplete.
    identity_uses: tuple[tuple[str, str, str, str], ...] = (
        ("POST", "/orders/checkout", "request.body.email", "irrelevant"),
        ("POST", "/orders/checkout", "request.body.user_id", "equality"),
        ("POST", "/orders/checkout", "http_out.quote.request.user_id", "equality"),
        ("POST", "/orders/checkout", "db.execute.orders.user_id", "equality"),
        ("POST", "/orders/checkout", "db.execute.orders.id", "irrelevant"),
        ("POST", "/orders/checkout", "auth.verify.claims.sub", "equality"),
        ("POST", "/admin/inventory/adjust", "auth.verify.claims.sub", "irrelevant"),
        ("POST", "/admin/cache/refresh", "auth.verify.claims.sub", "irrelevant"),
    )
    excluded_body_paths: tuple[str, ...] = ("/login",)

    @classmethod
    def from_env(cls) -> STConfig:
        """Build STConfig from environment variables with spec defaults."""
        return cls(
            mode=_env_mode(),
            max_body_bytes=_env_int("ST_MAX_BODY_BYTES", 64 * 1024),
            max_event_bytes=_env_int("ST_MAX_EVENT_BYTES", 16 * 1024),
            staging_bytes=_env_int("ST_STAGING_BYTES", 256 * 1024),
            max_inflight_recorded=_env_int("ST_MAX_INFLIGHT_RECORDED", 32),
            memory_sink_records=_env_int("ST_MEMORY_SINK_RECORDS", 128),
            memory_sink_bytes=_env_int("ST_MEMORY_SINK_BYTES", 16 * 1024 * 1024),
        )
