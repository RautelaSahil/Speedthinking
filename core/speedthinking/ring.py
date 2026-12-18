"""Loop-owned history. Only finalized recorder models enter this module."""
from __future__ import annotations

from collections import Counter, deque
from dataclasses import dataclass

from .events import FailureInfo, RequestRecord


@dataclass(frozen=True, slots=True, eq=False)
class Entry:
    record: RequestRecord
    failure: FailureInfo | None
    at: float
    start: float
    size: int

    @classmethod
    def capture(cls, record, failure, now):
        size = record.approx_bytes + 170 * len(record.events)
        for item in [failure, *record.associated_failures]:
            if item:
                size += 192 + len(item.exc_type) + sum(
                    60 + len(f["file"]) + len(f["func"]) + (96 if "code_sha256" in f else 0)
                    for f in item.frames
                )
        start = record.started_mono if record.started_mono is not None else now
        return cls(record, failure, now, start, max(512, size))


class Retention:
    """One payload charge per entry, plus a fixed charge per owner."""
    def __init__(self, limit: int, staging: int):
        self.limit = limit
        self.used = self.peak = staging
        self.refs: Counter[Entry] = Counter()

    def acquire(self, entry: Entry) -> bool:
        charge = 64 + (0 if entry in self.refs else entry.size)
        if self.used + charge > self.limit:
            return False
        self.used += charge
        self.peak = max(self.used, self.peak)
        self.refs[entry] += 1
        return True

    def release(self, entry: Entry):
        assert self.refs[entry] > 0
        self.refs[entry] -= 1
        self.used -= 64
        if not self.refs[entry]:
            del self.refs[entry]
            self.used -= entry.size


class LossLedger:
    """Completed omissions indexed by last affected time, coalesced on overflow."""
    def __init__(self, capacity=1024):
        self.entries = deque()
        self.capacity = capacity
        self.uncertain_until = float("-inf")

    def add(self, at, reason):
        if len(self.entries) >= self.capacity:
            old, _ = self.entries.popleft()
            self.uncertain_until = max(old, self.uncertain_until)
        self.entries.append((at, reason))

    def since(self, cutoff):
        # Evictions can report older timestamps than recent admission losses.
        result = Counter(reason for at, reason in self.entries if at >= cutoff)
        if self.uncertain_until >= cutoff:
            result["unknown_overflow"] = 1
        return result


class RingBuffer:
    def __init__(self, cfg, budget):
        self.items: deque[Entry] = deque()
        self.bytes = 0
        self.limit = cfg.ring_bytes
        self.window = cfg.pre_window_s
        self.budget = budget
        self.loss = LossLedger()

    def _pop(self, lost=False):
        entry = self.items.popleft()
        self.bytes -= entry.size
        self.budget.release(entry)
        if lost:
            self.loss.add(entry.at, "evicted")

    def expire(self, now):
        while self.items and self.items[0].at < now - self.window:
            self._pop()

    def append(self, entry):
        self.expire(entry.at)
        if entry.size > self.limit:
            self.loss.add(entry.at, "oversize")
            return
        while self.bytes + entry.size > self.limit:
            self._pop(True)
        if not self.budget.acquire(entry):
            self.loss.add(entry.at, "retention")
            return
        self.items.append(entry)
        self.bytes += entry.size

    def snapshot(self, now):
        self.expire(now)
        return tuple(self.items)

    def clear(self):
        while self.items:
            self._pop()


@dataclass(frozen=True, slots=True)
class Job:
    pre: tuple[Entry, ...]
    trigger: Entry
    post: tuple[Entry, ...]
    pre_seconds: float
    post_seconds: float
    reason: str
    pre_loss: dict[str, int]
    post_loss: dict[str, int]
    in_flight: int
