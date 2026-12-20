"""One disk-backed outbox per recorder and API destination."""
import hashlib
import random
import threading
import time
from dataclasses import replace

from .cloud import AwsStore, CloudError
from .sinks import LocalSink
from .assembler import SpoolFull
from .store import valid_id
from .activity import log


class AwsSink:
    def __init__(self, cfg, store=None):
        self.store = store or AwsStore(cfg.spool_dir)
        # Never forward old incidents or a different project's backlog automatically.
        endpoint = hashlib.sha256(self.store.base.encode()).hexdigest()[:24]
        self.directory = self.store.root / ".aws-outbox" / endpoint
        self.disk = LocalSink(replace(cfg, spool_dir=str(self.directory),
                                      max_package_bytes=min(5 << 20, cfg.max_package_bytes)))
        self.lock = threading.Lock()
        self.wake = threading.Event()
        self.stop = threading.Event()
        self.failed = set()
        self.acknowledged = 0
        self.last_receipt = None
        self.confirmed_at = None
        self.failure = None
        self.thread = threading.Thread(target=self._run, name="st-upload", daemon=True)
        self.thread.start()

    def _files(self):
        for path in self.directory.glob("ST-*.tar.gz"):
            if path.is_symlink() or not path.is_file():
                continue
            try:
                valid_id(path.name[:-7])
            except ValueError:
                continue
            yield path

    def snapshot(self):
        with self.lock:
            files = set(self._files())
            return dict(pending=len(files - self.failed), failed=len(files & self.failed),
                        published=self.acknowledged, error=self.failure, receipt=self.last_receipt,
                        confirmed_at=self.confirmed_at)

    def write(self, job):
        # Only assembly and directory mutations take this lock. No network calls.
        with self.lock:
            try:
                size = self.disk.write(job)
            except SpoolFull:
                self.failure = "Outbox full"
                raise
            except OSError:
                self.failure = "Outbox unavailable"
                raise
        self.wake.set()
        return size

    def _upload(self, path):
        deadline = time.monotonic() + 35
        for attempt in range(4):
            if self.stop.is_set():
                return
            try:
                digest = self.store.publish(path, deadline)
            except CloudError as exc:
                if (attempt == 3 or not (exc.retry or exc.expired)
                        or time.monotonic() >= deadline):
                    raise
                delay = random.uniform(.1, .3) * 2**attempt
                log("upload_retry", incident=path.name[:-7], reason=exc.reason,
                    attempt=attempt+2, delay_ms=int(delay*1000))
                self.stop.wait(delay)
                continue
            with self.lock:
                path.unlink()
                self.acknowledged += 1
                self.last_receipt = dict(incident=path.name[:-7], digest=digest)
                self.confirmed_at = time.time()
                if not self.failed:
                    self.failure = None
            return

    def _run(self):
        while not self.stop.is_set():
            self.wake.clear()
            try:
                with self.lock:
                    pending = sorted(set(self._files()) - self.failed)
                for path in pending:
                    if self.stop.is_set():
                        return
                    try:
                        self._upload(path)
                    except Exception as exc:
                        log("upload_failed", incident=path.name[:-7], reason=exc.reason if isinstance(exc, CloudError)
                            else "disk" if isinstance(exc, OSError) else "invalid_archive")
                        with self.lock:
                            self.failed.add(path)
                            self.failure = str(exc) if isinstance(exc, CloudError) else "Upload failed"
            except OSError:
                log("outbox_unavailable")
                self.failure = "Outbox unavailable"
            self.wake.wait(30)

    def close(self):
        # Unacknowledged files remain durable. The next startup reconciles them.
        self.stop.set()
        self.wake.set()
