"""Randomness boundary adapters (RealRand and RecordingRand)."""

from __future__ import annotations

import os
import random
from typing import Callable, Protocol

from speedthinking.recorder import record_sync


class Rand(Protocol):
    """Protocol for non-secret randomness."""

    def random(self) -> float: ...
    def hex(self, nbytes: int) -> str: ...


class RealRand:
    """Real non-secret randomness adapter."""

    def random(self) -> float:
        return random.random()

    def hex(self, nbytes: int) -> str:
        return os.urandom(nbytes).hex()


class RecordingRand:
    """Recording wrapper around a Rand implementation."""

    def __init__(
        self,
        inner: Rand,
        *,
        get_mode: Callable[[], str],
        on_recorder_error: Callable[[], None] | None = None,
    ) -> None:
        self._inner = inner
        self._get_mode = get_mode
        self._on_recorder_error = on_recorder_error

    def random(self) -> float:
        return record_sync(
            mode=self._get_mode(),
            kind="rand",
            op="random",
            fn=self._inner.random,
            capture_args=lambda: ({}, False),
            capture_result=lambda val: ({"value": float(val)}, False),
            on_recorder_error=self._on_recorder_error,
        )

    def hex(self, nbytes: int) -> str:
        n = int(nbytes)
        return record_sync(
            mode=self._get_mode(),
            kind="rand",
            op="hex",
            fn=lambda: self._inner.hex(n),
            capture_args=lambda: ({"nbytes": n}, False),
            capture_result=lambda val: ({"value": str(val)}, False),
            on_recorder_error=self._on_recorder_error,
        )
