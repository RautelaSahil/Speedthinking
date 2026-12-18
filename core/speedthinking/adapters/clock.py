"""Clock boundary adapters (RealClock and RecordingClock)."""

from __future__ import annotations

import time
from typing import Callable, Protocol

from speedthinking.recorder import record_sync


class Clock(Protocol):
    """Protocol for wall-clock and monotonic time reads."""

    def now(self) -> float: ...
    def monotonic(self) -> float: ...


class RealClock:
    """Real system clock using time.time() and time.monotonic()."""

    def now(self) -> float:
        return time.time()

    def monotonic(self) -> float:
        return time.monotonic()


class RecordingClock:
    """Recording wrapper around a Clock implementation."""

    def __init__(
        self,
        inner: Clock,
        *,
        get_mode: Callable[[], str],
        on_recorder_error: Callable[[], None] | None = None,
    ) -> None:
        self._inner = inner
        self._get_mode = get_mode
        self._on_recorder_error = on_recorder_error

    def now(self) -> float:
        return record_sync(
            mode=self._get_mode(),
            kind="clock",
            op="now",
            fn=self._inner.now,
            capture_args=lambda: ({}, False),
            capture_result=lambda val: ({"value": float(val)}, False),
            on_recorder_error=self._on_recorder_error,
        )

    def monotonic(self) -> float:
        return record_sync(
            mode=self._get_mode(),
            kind="clock",
            op="monotonic",
            fn=self._inner.monotonic,
            capture_args=lambda: ({}, False),
            capture_result=lambda val: ({"value": float(val)}, False),
            on_recorder_error=self._on_recorder_error,
        )
