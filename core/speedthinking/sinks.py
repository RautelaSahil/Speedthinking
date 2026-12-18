"""Lightweight bounded completed-request sinks for Speedthinking."""

from __future__ import annotations

from collections import deque
from typing import Protocol

from speedthinking.events import FailureInfo, RequestRecord


class RecordSink(Protocol):
    """Non-blocking, lightweight destination for completed request records."""

    def emit(self, record: RequestRecord, failure: FailureInfo | None) -> None: ...


class MemorySink:
    """Bounded in-memory ring-like collector enforcing both count and payload byte caps."""

    def __init__(self, *, max_records: int = 128, max_bytes: int = 16 * 1024 * 1024) -> None:
        self.max_records = max(1, max_records)
        self.max_bytes = max(1, max_bytes)
        self._items: deque[tuple[RequestRecord, FailureInfo | None, int]] = deque()
        self.total_bytes: int = 0
        self.evicted_count: int = 0

    def emit(self, record: RequestRecord, failure: FailureInfo | None) -> None:
        """Append record+failure, evicting oldest entries if count or byte cap is exceeded."""
        size = max(1, record.approx_bytes)
        if size > self.max_bytes:
            self.evicted_count += 1
            return
        while self._items and (
            len(self._items) >= self.max_records or (self.total_bytes + size) > self.max_bytes
        ):
            _, _, old_size = self._items.popleft()
            self.total_bytes -= old_size
            self.evicted_count += 1
        self._items.append((record, failure, size))
        self.total_bytes += size

    def items(self) -> list[tuple[RequestRecord, FailureInfo | None]]:
        """Return a shallow list of stored (record, failure) pairs."""
        return [(rec, fail) for rec, fail, _ in self._items]

    def clear(self) -> None:
        """Drop all stored records and reset byte accounting."""
        self._items.clear()
        self.total_bytes = 0

    def __len__(self) -> int:
        return len(self._items)
