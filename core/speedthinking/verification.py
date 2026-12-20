"""Verification consumes recorded results. Only declared, void effects may be proposed."""
from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass

from .events import Event
from .matching import ReplayCursor
from .package import InvalidPackage


class JobError(Exception):
    """Contract or infrastructure error, distinct from an application divergence."""


@dataclass(frozen=True)
class VerifyResult:
    request: dict
    status: int
    body: object
    matched: tuple[Event, ...]
    proposed: tuple[tuple[str, dict], ...]


class VerifyCursor(ReplayCursor):
    def __init__(self, step, check):
        super().__init__(step.record.req, step.record.events)
        self.check = check
        self.request = step.request.args["body"]
        self.effects = frozenset(getattr(check, "effects", ()))
        self.proposed = []
        self.response = None
        self.calls = []
        self.index = defaultdict(deque)
        self.writes = defaultdict(deque)
        self.required = defaultdict(set)
        self.failed = set()
        self.ends = {}
        self.segment = 0
        # Even segments are outside transactions. Odd segments each identify
        # one BEGIN, so identical SQL cannot migrate between transactions.
        segment = 0
        for event in self._events:
            k, op = event.kind, event.op
            self.index[segment, k, op, event.fp].append(event)
            if k == "db" and op in ("begin", "commit", "rollback"):
                if (op == "begin") == bool(segment % 2) or event.error:
                    raise InvalidPackage("invalid transaction sequence")
                if op != "begin":
                    self.ends[segment] = op
                segment += 1
            elif k == "db" and op in ("execute", "query"):
                self.required[segment].add(event.seq)
            if (k, op) in {("db", "execute"), ("cache", "set"), ("cache", "delete")}:
                self.writes[segment].append(event.seq)
        if segment % 2:
            raise InvalidPackage("unclosed recorded transaction")
        self.used = set()

    def unused_indices(self):
        return [e.seq for e in self._events if e.seq not in self.used]

    def consume(self, kind, op, fp, args=None):
        if self.divergences or self.unsupported:
            return super().consume(kind, op, fp, args)
        segment = self.segment
        queue = self.index.get((segment, kind, op, fp))
        if not queue:
            self._propose(kind, op, args or {})
            return None
        event = queue.popleft()
        if (kind, op) in {("db", "execute"), ("cache", "set"), ("cache", "delete")}:
            if self.writes[segment].popleft() != event.seq:
                self.fail("write order changed")
        if kind == "db":
            if op in ("execute", "query"):
                self.required[segment].remove(event.seq)
                if event.error:
                    self.failed.add(segment)
            elif op in ("commit", "rollback", "begin"):
                if op == "commit" and (self.required[segment] or segment in self.failed):
                    self.fail("incomplete transaction")
                self.segment += 1
        self.used.add(event.seq)
        self._idx += 1
        self.matched.append(event)
        self.calls.append((event.kind, event.op, event.seq))
        return event

    def _propose(self, kind, op, args):
        effect = f"{kind}.{op}"
        seg = self.segment
        if effect not in self.effects or any(name == effect for name, _ in self.proposed):
            self.fail("unmatched verification boundary", actual=effect)
        if effect == "db.commit":
            if (self.ends.get(seg) != "rollback" or self.required[seg]
                    or seg in self.failed or self.writes[seg]):
                self.fail("unsafe proposed commit")
            self.segment += 1
        elif effect in ("cache.delete", "cache.set"):
            sku = self.request.get("sku") if isinstance(self.request, dict) else None
            if not sku or args.get("key") != f"stock:{sku}":
                self.fail("wrong cache key")
            if effect == "cache.delete" and not seg % 2:
                self.fail("cache deletion outside transaction")
            if effect == "cache.set" and not any(name == "db.commit" for name, _ in self.proposed):
                self.fail("cache update before proposed commit")
        else:
            self.fail("effect requires recorded result")
        self.proposed.append((effect, args))
        self.calls.append((kind, "proposed_" + op, None))

    def evaluate(self):
        try:
            body = self.response.json()
        except ValueError:
            body = None
        result = VerifyResult(self.request, self.response.status_code, body,
                              tuple(self.matched), tuple(self.proposed))
        try:
            failures = self.check(result)
        except BaseException as exc:
            raise JobError("assertion runner failed") from exc
        if type(failures) is not list or any(type(f) is not str or not f.strip() for f in failures):
            raise JobError("invalid assertion return")
        return failures
