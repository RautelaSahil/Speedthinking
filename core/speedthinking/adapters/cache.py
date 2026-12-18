"""In-process bounded TTL cache adapters (TTLCache and RecordingCache)."""

from __future__ import annotations

import copy
import threading
import time
from collections import OrderedDict
from typing import Any, Callable, Protocol

from speedthinking.adapters.clock import Clock
from speedthinking.recorder import record_sync
from speedthinking.redact import redact_cache_key, redact_cache_value


class Cache(Protocol):
    """Protocol for key/value TTL cache."""

    def get(self, key: str) -> Any | None: ...
    def set(self, key: str, value: Any, ttl_s: float) -> None: ...
    def delete(self, key: str) -> None: ...


class TTLCache:
    """Thread-safe bounded in-process TTL cache."""

    def __init__(self, *, max_entries: int = 1024, clock: Clock | None = None) -> None:
        self._max_entries = max(1, max_entries)
        self._clock = clock
        self._lock = threading.RLock()
        self._data: OrderedDict[str, tuple[Any, float]] = OrderedDict()

    def _now(self) -> float:
        return self._clock.monotonic() if self._clock is not None else time.monotonic()

    def _purge_expired(self, now: float) -> None:
        expired = [k for k, (_, exp) in self._data.items() if now >= exp]
        for k in expired:
            self._data.pop(k, None)

    def get(self, key: str) -> Any | None:
        with self._lock:
            item = self._data.get(key)
            if item is None:
                return None
            val, exp = item
            if self._now() >= exp:
                self._data.pop(key, None)
                return None
            self._data.move_to_end(key)
            return copy.deepcopy(val)

    def set(self, key: str, value: Any, ttl_s: float) -> None:
        with self._lock:
            now = self._now()
            if ttl_s <= 0:
                self._data.pop(key, None)
                return
            self._purge_expired(now)
            if key in self._data:
                self._data.move_to_end(key)
            elif len(self._data) >= self._max_entries:
                self._data.popitem(last=False)
            self._data[key] = (copy.deepcopy(value), now + ttl_s)

    def delete(self, key: str) -> None:
        with self._lock:
            self._data.pop(key, None)

    def clear(self) -> None:
        with self._lock:
            self._data.clear()

    def __len__(self) -> int:
        with self._lock:
            self._purge_expired(self._now())
            return len(self._data)


class RecordingCache:
    """Recording wrapper around Cache with key-prefix allowlist redaction."""

    def __init__(
        self,
        inner: Cache,
        *,
        get_mode: Callable[[], str],
        on_recorder_error: Callable[[], None] | None = None,
    ) -> None:
        self._inner = inner
        self._get_mode = get_mode
        self._on_recorder_error = on_recorder_error

    def get(self, key: str) -> Any | None:
        def _capture_args() -> tuple[dict[str, Any], bool]:
            red_key, inc = redact_cache_key(key)
            return {"key": red_key}, inc

        def _capture_result(val: Any) -> tuple[dict[str, Any], bool]:
            red_val, inc = redact_cache_value(key, val)
            return {"hit": val is not None, "value": red_val}, inc

        return record_sync(
            mode=self._get_mode(),
            kind="cache",
            op="get",
            fn=lambda: self._inner.get(key),
            capture_args=_capture_args,
            capture_result=_capture_result,
            on_recorder_error=self._on_recorder_error,
        )

    def set(self, key: str, value: Any, ttl_s: float) -> None:
        ttl = float(ttl_s)

        def _capture_args() -> tuple[dict[str, Any], bool]:
            red_key, key_inc = redact_cache_key(key)
            red_val, val_inc = redact_cache_value(key, value)
            return {"key": red_key, "value": red_val, "ttl_s": ttl}, (key_inc or val_inc)

        record_sync(
            mode=self._get_mode(),
            kind="cache",
            op="set",
            fn=lambda: self._inner.set(key, value, ttl),
            capture_args=_capture_args,
            capture_result=lambda _: ({"ok": True}, False),
            on_recorder_error=self._on_recorder_error,
        )

    def delete(self, key: str) -> None:
        def _capture_args() -> tuple[dict[str, Any], bool]:
            red_key, inc = redact_cache_key(key)
            return {"key": red_key}, inc

        record_sync(
            mode=self._get_mode(),
            kind="cache",
            op="delete",
            fn=lambda: self._inner.delete(key),
            capture_args=_capture_args,
            capture_result=lambda _: ({"ok": True}, False),
            on_recorder_error=self._on_recorder_error,
        )
