"""Configuration limits and environment defaults for Speedthinking."""

from __future__ import annotations

import os
import math
from dataclasses import dataclass
from typing import Literal

STMode = Literal["off", "record", "replay"]


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        value = int(raw)
        return value if value > 0 else default
    except ValueError:
        return default


def _seconds(name: str, default: float) -> float:
    try:
        value = float(os.getenv(name, str(default)))
        return value if math.isfinite(value) and value >= 0 else default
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
    sink: str = "local"
    spool_dir: str = "st_spool"
    app_version: str = ""
    demo_generated_order_ids: bool = False
    pre_window_s: float = 30
    post_window_s: float = 15
    post_max_requests: int = 50
    ring_bytes: int = 16 << 20
    post_bytes: int = 8 << 20
    max_package_bytes: int = 5 << 20
    retention_bytes: int = 48 << 20
    spool_bytes: int = 256 << 20
    upload_queue: int = 1
    cooldown_s: float = 60
    retry_cooldown_s: float = 2
    shutdown_timeout_s: float = 5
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
            sink=os.getenv("ST_SINK", "local").lower(),
            spool_dir=os.getenv("ST_SPOOL_DIR") or "st_spool",
            app_version=os.getenv("ST_APP_VERSION", "")[:128],
            pre_window_s=_seconds("ST_PRE_WINDOW_S", 30),
            post_window_s=_seconds("ST_POST_WINDOW_S", 15),
            post_max_requests=_env_int("ST_POST_MAX_REQUESTS", 50),
            ring_bytes=_env_int("ST_RING_BYTES", 16 << 20),
            post_bytes=_env_int("ST_POST_BYTES", 8 << 20),
            max_package_bytes=_env_int("ST_MAX_PACKAGE_BYTES", 5 << 20),
            retention_bytes=_env_int("ST_RETENTION_BYTES", 48 << 20),
            spool_bytes=_env_int("ST_SPOOL_BYTES", 256 << 20),
            upload_queue=_env_int("ST_UPLOAD_QUEUE", 1),
            cooldown_s=_seconds("ST_COOLDOWN_S", 60),
            retry_cooldown_s=_seconds("ST_RETRY_COOLDOWN_S", 2),
            shutdown_timeout_s=_seconds("ST_SHUTDOWN_TIMEOUT_S", 5),
            max_body_bytes=_env_int("ST_MAX_BODY_BYTES", 64 * 1024),
            max_event_bytes=_env_int("ST_MAX_EVENT_BYTES", 16 * 1024),
            staging_bytes=_env_int("ST_STAGING_BYTES", 256 * 1024),
            max_inflight_recorded=_env_int("ST_MAX_INFLIGHT_RECORDED", 32),
            memory_sink_records=_env_int("ST_MEMORY_SINK_RECORDS", 128),
            memory_sink_bytes=_env_int("ST_MEMORY_SINK_BYTES", 16 * 1024 * 1024),
        )
