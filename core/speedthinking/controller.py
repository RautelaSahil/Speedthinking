"""One loop owns capture state. Only publication runs on a worker."""
from __future__ import annotations

import asyncio
import contextvars
import time
from collections import Counter, OrderedDict, deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from itertools import chain

from .assembler import PackageTooLarge
from .activity import log, request_finished
from .ring import Entry, Job, Retention, RingBuffer
from .sinks import LocalSink, SpoolFull


@dataclass
class Window:
    pre: tuple[Entry, ...]
    trigger: Entry
    deadline: float
    pre_loss: dict[str, int]
    post: list[Entry] = field(default_factory=list)
    post_loss: Counter = field(default_factory=Counter)
    size: int = 0


class IncidentController:
    def __init__(self, cfg, writer=None, clock=time.monotonic):
        self.loop = asyncio.get_running_loop()
        self.cfg = cfg
        self.clock = clock
        self.started = clock()
        if cfg.retention_bytes < cfg.staging_bytes * cfg.max_inflight_recorded + 576:
            raise ValueError("Retention must cover staging and at least one record")
        if writer is None and cfg.sink == "aws":
            from .outbox import AwsSink
            writer = AwsSink(cfg)
        self.writer = writer if writer is not None else LocalSink(cfg)
        self.budget = Retention(cfg.retention_bytes, cfg.staging_bytes * cfg.max_inflight_recorded)
        self.ring = RingBuffer(cfg, self.budget)
        self.window: Window | None = None
        self.timer = None
        self.pending = set()
        self.cooldown = OrderedDict()
        self.queue = deque()
        self.worker = ThreadPoolExecutor(max_workers=1, thread_name_prefix="st-local")
        self.running = None
        self.idle = asyncio.Event()
        self.idle.set()
        self.closed = False
        self.stats = Counter()
        self.active = self.skipped = 0
        self.recorded = 0
        self.last_recorded = None

    def admission(self, accepted, entering):
        if self.closed or asyncio.get_running_loop() is not self.loop:
            return
        if accepted:
            self.active += 1 if entering else -1
        else:
            self.skipped += 1 if entering else -1
            if entering:
                log("admission_dropped")
                self._expire(self.clock())
                if self.window:
                    self.window.post_loss["admission"] += 1
            else:
                self.ring.loss.add(self.clock(), "admission")

    def lost(self):
        log("finalization_failed")
        if not self.closed and asyncio.get_running_loop() is self.loop:
            now = self.clock()
            self._expire(now)
            self.ring.loss.add(now, "finalization")
            if self.window:
                self.window.post_loss["finalization"] += 1

    def _expire(self, now):
        if self.window and now >= self.window.deadline:
            self._finish("deadline", self.window.deadline)

    def _timeout(self, window):
        if self.window is window:
            self._expire(self.clock())
            if self.window is window:  # early timer wakeup
                self._schedule(window)

    def _schedule(self, window):
        try:
            self.timer = self.loop.call_later(max(0, window.deadline-self.clock()),
                                              self._timeout, window, context=contextvars.Context())
        except Exception:
            self.stats["timer_errors"] += 1
            self._finish("timer_error", self.clock())

    def _cool(self, sig, success):
        self.pending.discard(sig)
        self.cooldown[sig] = self.clock() + (self.cfg.cooldown_s if success else self.cfg.retry_cooldown_s)
        self.cooldown.move_to_end(sig)
        if len(self.cooldown) > 1024:
            self.cooldown.popitem(last=False)

    def emit(self, record, failure):
        if self.closed or asyncio.get_running_loop() is not self.loop:
            return
        now = self.clock()
        self._expire(now)
        entry = Entry.capture(record, failure, now)
        request_finished(record)
        if self.window:
            window = self.window
            reason = None
            if window.size + entry.size > self.cfg.post_bytes:
                reason = "post_bytes"
            elif not self.budget.acquire(entry):
                reason = "retention"
            if reason:
                log("post_dropped", req=record.req, reason=reason)
                window.post_loss[reason] += 1
                self._finish(reason, now)
            else:
                window.post.append(entry)
                if failure:
                    log("failure_merged", req=record.req, trigger=window.trigger.record.req)
                window.size += entry.size
                if len(window.post) >= self.cfg.post_max_requests:
                    self._finish("post_count", now)
                elif window.size == self.cfg.post_bytes:
                    self._finish("post_bytes", now)
        elif failure:
            sig = failure.signature
            if sig in self.pending or now < self.cooldown.get(sig, float("-inf")):
                self.stats["suppressed"] += 1
                log("suppressed", req=record.req, reason="pending" if sig in self.pending else "cooldown",
                    remaining_ms=max(0, int((self.cooldown.get(sig, now)-now)*1000)))
            else:
                self._open(entry)
        self.ring.append(entry)
        if self.ring.items and self.ring.items[-1] is entry:
            self.recorded += 1
            self.last_recorded = time.time()
        else:
            log("history_dropped", req=record.req)

    def _open(self, trigger):
        now = trigger.at
        pre = self.ring.snapshot(now)
        sig = trigger.failure.signature
        acquired = []
        for item in chain((trigger,), pre):
            if not self.budget.acquire(item):
                for prev in acquired:
                    self.budget.release(prev)
                self.stats["retention_rejections"] += 1
                log("trigger_rejected", reason="retention", req=trigger.record.req)
                self._cool(sig, False)
                return
            acquired.append(item)
        loss = self.ring.loss.since(now-self.cfg.pre_window_s)
        if self.skipped:
            loss["admission"] += self.skipped
        self.pending.add(sig)
        self.window = Window(pre, trigger, now+self.cfg.post_window_s, dict(loss))
        log("triggered", req=trigger.record.req, post_seconds=self.cfg.post_window_s)
        if self.cfg.post_window_s:
            self._schedule(self.window)
        else:
            self._finish("deadline", now)

    def _finish(self, reason, now):
        w, self.window = self.window, None
        log("window_closed", req=w.trigger.record.req, reason=reason, post=len(w.post))
        if self.timer:
            self.timer.cancel()
            self.timer = None
        job = Job(w.pre, w.trigger, tuple(w.post),
                  min(self.cfg.pre_window_s, w.trigger.at-self.started),
                  now-w.trigger.at, reason, w.pre_loss, dict(w.post_loss), self.active+self.skipped)
        if self.running is None:
            self._submit(job)
        elif len(self.queue) < self.cfg.upload_queue:
            self.queue.append(job)
        else:
            self._release(job, "queue_full")

    def _submit(self, job):
        self.idle.clear()
        try:
            self.running = self.loop.run_in_executor(self.worker, self.writer.write, job)
        except Exception:
            self._release(job, "submit_errors")
            while self.queue:
                self._release(self.queue.popleft(), "submit_errors")
            self.idle.set()
            if self.closed:
                self.worker.shutdown(wait=False)
            return
        self.running.add_done_callback(lambda f: self._done(job, f), context=contextvars.Context())

    def _release(self, job, outcome):
        for item in chain(job.pre, (job.trigger,), job.post):
            self.budget.release(item)
        self.stats[outcome] += 1
        log(outcome, req=job.trigger.record.req)
        self._cool(job.trigger.failure.signature, outcome in ("published", "spooled"))

    def _done(self, job, future):
        self.running = None
        try:
            self.stats["last_package_bytes"] = future.result()
            self.stats["last_latency_ms"] = int((self.clock()-job.trigger.at)*1000)
            outcome = "spooled" if self.cfg.sink == "aws" else "published"
        except PackageTooLarge:
            outcome = "oversize_packages"
        except SpoolFull:
            outcome = "quota_rejections"
        except OSError:
            outcome = "write_errors"
        except Exception:
            outcome = "assembly_errors"
        self._release(job, outcome)
        if self.queue:
            self._submit(self.queue.popleft())
        else:
            self.idle.set()
            if self.closed:
                self.worker.shutdown(wait=False)

    def stop(self):
        if self.closed:
            return
        self.closed = True
        if self.cfg.sink == "aws" and hasattr(self.writer, "close"):
            self.writer.close()
        now = self.clock()
        self._expire(now)
        if self.window:
            self._finish("shutdown", now)
        self.ring.clear()
        if self.running is None:
            self.worker.shutdown(wait=False)

    async def aclose(self):
        self.stop()
        if self.idle.is_set():
            return
        try:
            await asyncio.wait_for(self.idle.wait(), self.cfg.shutdown_timeout_s)
        except asyncio.TimeoutError:
            while self.queue:
                self._release(self.queue.popleft(), "abandoned")
            # Never cancel or release a running write on timeout.
            self.stats["unfinished_at_timeout"] += int(self.running is not None)
