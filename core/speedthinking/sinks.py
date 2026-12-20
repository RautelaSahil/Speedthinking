"""Lightweight bounded completed-request sinks for Speedthinking."""

from __future__ import annotations

from collections import deque
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
from typing import Protocol

from speedthinking.events import FailureInfo, RequestRecord
from .assembler import assemble, SpoolFull
from .activity import log


class LocalSink:
    """One exclusive writer per local spool, invoked only on the worker."""
    def __init__(self, config):
        self.cfg = config
        self.directory = Path(config.spool_dir).absolute()
        self.version = config.app_version
        self.initialized = False

    def write(self, job):
        folder = self.directory
        folder.mkdir(mode=0o700, parents=True, exist_ok=True)
        if not self.initialized:
            for stale in folder.glob(".speedthinking-*.tmp"):
                stale.unlink(missing_ok=True)
            self.initialized = True
        if not self.version:
            try:
                self.version = subprocess.check_output(
                    ["git", "rev-parse", "--short", "HEAD"], stderr=subprocess.DEVNULL,
                    env={k: v for k, v in os.environ.items() if not k.startswith(("AWS_", "ST_"))},
                    text=True, timeout=1).strip()
            except (OSError, subprocess.SubprocessError):
                self.version = "unknown"
        available = self.cfg.spool_bytes - sum(p.stat().st_size for p in folder.glob("ST-*.tar.gz"))
        if available <= 0:
            raise SpoolFull
        for _ in range(5):
            name = "ST-" + secrets.token_hex(4)
            tmp = tempfile.NamedTemporaryFile(dir=folder, prefix=".speedthinking-", suffix=".tmp", delete=False)
            try:
                with tmp:
                    size = assemble(tmp, job, self.cfg, name, self.version, available)
                try:
                    # Windows rename refuses an existing destination. POSIX
                    # rename overwrites it, so use an exclusive link there.
                    publish = os.rename if os.name == "nt" else os.link
                    publish(tmp.name, folder / (name + ".tar.gz"))
                except FileExistsError:
                    continue
                log("archive_saved", req=job.trigger.record.req, incident=name, size=size)
                return size
            finally:
                Path(tmp.name).unlink(missing_ok=True)
        raise FileExistsError("Incident ID retries exhausted")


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
