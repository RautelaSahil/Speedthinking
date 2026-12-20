"""Worker-only, bounded streaming archive assembly."""
from __future__ import annotations

import gzip
import hashlib
import platform
import tarfile
from collections import Counter
from datetime import datetime, timezone
from itertools import chain

import orjson

from .ring import Job


class PackageTooLarge(Exception):
    pass


class SpoolFull(Exception):
    pass


class LimitedWriter:
    def __init__(self, file, limit, quota):
        self.file = file
        self.limit = limit
        self.quota = quota

    def write(self, data):
        end = self.file.tell() + len(data)
        if self.quota < self.limit and end > self.quota:
            raise SpoolFull
        if end > self.limit:
            raise PackageTooLarge
        return self.file.write(data)


class ChunkReader:
    """Adapt an iterator of serialized lines to tarfile's exact-size reads."""
    def __init__(self, chunks):
        self.chunks = iter(chunks)
        self.pending = bytearray()

    def read(self, size):
        while len(self.pending) < size:
            part = next(self.chunks, None)
            if part is None:
                break
            self.pending.extend(part)
        data = self.pending[:size]
        del self.pending[:size]
        return data


def member(archive, name, size, chunks):
    info = tarfile.TarInfo(name)
    info.size = size
    info.mode = 0o600
    archive.addfile(info, ChunkReader(chunks))


def event_lines(entries):
    seq = 0
    for phase, entry in entries:
        for event in entry.record.events:
            data = event.model_dump()
            data.update(seq=seq, phase=phase)
            yield orjson.dumps(data, option=orjson.OPT_APPEND_NEWLINE)
            seq += 1


def _outcome(entry):
    r, failure = entry.record, entry.failure
    status = next((e.args.get("status_code") for e in r.events if e.kind == "response"), None)
    kind = "response"
    if failure:
        if failure.exc_type == "HTTP5xx":
            kind = "http5xx"
        else:
            kind = "raise" if any(e.kind == "exception" and e.op == "raise" for e in r.events) else "report"
    return dict(version=1, kind=kind, status=status, body_class=r.response_class,
                exc_type=failure.exc_type if failure else None,
                signature=failure.signature if failure else None)


def report_chunks(report, entries, anchor):
    # The per-request timing table is the only large report field.
    yield orjson.dumps(report)[:-1] + b',"timings":['
    for i, (phase, entry) in enumerate(entries):
        if i:
            yield b","
        r = entry.record
        yield orjson.dumps(dict(req=r.req, phase=phase, started_ns=r.started_ns, ended_ns=r.ended_ns,
                               start_s=entry.start-anchor, completion_s=entry.at-anchor,
                               outcome=_outcome(entry)))
    yield b"]}"


def counts(entries, signature):
    rules = Counter()
    totals = Counter(dict(requests=0, failures=0, dropped_events=0, truncated_events=0,
                          secondary_failures=0, repeats=0))
    for phase, entry in entries:
        r = entry.record
        totals["requests"] += 1
        totals["failures"] += int(entry.failure is not None) + len(r.associated_failures)
        totals["dropped_events"] += r.dropped_events
        totals["truncated_events"] += r.truncated_events
        rules.update(r.redactions)
        if phase == "post" and entry.failure:
            totals["repeats" if entry.failure.signature == signature else "secondary_failures"] += 1
        totals["secondary_failures"] += len(r.associated_failures)
    return {**totals, "redactions": dict(rules)}


def incomplete(entry):
    r = entry.record
    return bool(r.incomplete or r.degraded or r.cancelled or r.dropped_events or r.truncated_events
                or r.essential_redaction or any(e.incomplete for e in r.events)
                or not any(e.kind == "request" for e in r.events))


def describe(job, cfg, entries, trimmed, pre_cut, post_cut):
    root = job.trigger
    sig = root.failure.signature
    kept = counts(entries, sig)
    observed = counts(chain(entries, trimmed), sig)
    removed = counts(trimmed, sig)
    repro = not (job.pre_loss or pre_cut or incomplete(root) or any(map(incomplete, job.pre)))
    complete = bool(repro and not post_cut and not job.post_loss and job.reason == "deadline"
                    and job.pre_seconds >= cfg.pre_window_s and not any(map(incomplete, job.post)))
    coverage = {p: dict(retained=0, earliest_s=None, latest_s=None)
                for p in ("pre", "incident", "post")}
    secondary = []
    overlap = False
    last = float("-inf")
    for phase, entry in entries:
        r = entry.record
        overlap |= entry.start < last
        last = entry.at
        group = coverage[phase]
        if not group["retained"]:
            group["earliest_s"] = entry.at-root.at
        group["retained"] += 1
        group["latest_s"] = entry.at-root.at
        if not r.events:
            continue
        for f in chain((entry.failure,), r.associated_failures):
            if not f or len(secondary) >= 64:
                continue
            if f is entry.failure and (phase != "post" or f.signature == sig):
                continue
            secondary.append(dict(req=r.req, signature=f.signature, exc_type=f.exc_type))
    failure = root.failure.model_dump()
    failure.update(secondary_failures=secondary, repeat_count=kept["repeats"],
                   omitted_secondary_details=kept["secondary_failures"]-len(secondary))
    # Aggregate evidence only. Trimmed requests must never appear as references.
    failure["failure_counts"] = {name: {k: values[k] for k in
                                 ("failures", "secondary_failures", "repeats")}
                                 for name, values in (("observed", observed), ("retained", kept),
                                                      ("trimmed", removed))}
    signatures = Counter()
    for _, entry in trimmed:
        for item in chain((entry.failure,), entry.record.associated_failures):
            if item:
                key = item.signature
                if key not in signatures and len(signatures) >= 64:
                    key = "other"
                signatures[key] += 1
    failure["trimmed_signatures"] = dict(signatures)
    limitations = ["Completion order does not reconstruct concurrent execution."]
    if overlap or job.in_flight:
        limitations.append("Overlapping or unfinished requests observed.")
    report = dict(
        faithful=complete and repro, repro_inputs_complete=repro, interval_complete=complete,
        requested_pre_s=cfg.pre_window_s, requested_post_s=cfg.post_window_s,
        actual_pre_s=job.pre_seconds, actual_post_s=job.post_seconds, stop_reason=job.reason,
        trigger_completion_ns=root.record.ended_ns, ordering="completion",
        overlapping_requests=overlap, in_flight_at_cutoff=job.in_flight,
        limitations=limitations, pre_loss=job.pre_loss, post_loss=job.post_loss,
        evicted_requests=job.pre_loss.get("evicted", 0),
        trimmed_pre=pre_cut, trimmed_post=post_cut,
        observed=observed, retained=kept, trimmed=removed,
        redactions=kept["redactions"], dropped_events=kept["dropped_events"],
        truncated_events=kept["truncated_events"],
        essential_redaction=sorted({p for _, e in entries for p in e.record.essential_redaction}),
    )
    for phase, group in coverage.items():
        cut = {"pre": pre_cut, "incident": 0, "post": post_cut}[phase]
        loss = {"pre": job.pre_loss, "incident": {}, "post": job.post_loss}[phase]
        discarded = cut + sum(n for k, n in loss.items() if k != "unknown_overflow")
        report[phase] = dict(**group, trimmed=cut, observed_records=group["retained"]+cut,
                             known_discarded=discarded, observed_requests=group["retained"]+discarded,
                             uncertain="unknown_overflow" in loss)
    return failure, report


def assemble(file, job: Job, cfg, incident_id, version, limit):
    """Size/hash one line at a time, then stream directly through tar and gzip."""
    from . import __version__
    pre, post = len(job.pre), len(job.post)
    while True:
        entries = [("pre", e) for e in job.pre[len(job.pre)-pre:]]
        entries.append(("incident", job.trigger))
        entries.extend(("post", e) for e in job.post[:post])
        trimmed = [("pre", e) for e in job.pre[:len(job.pre)-pre]]
        trimmed.extend(("post", e) for e in job.post[post:])
        digest = hashlib.sha256()
        size = 0
        for line in event_lines(entries):
            size += len(line)
            digest.update(line)
        failure, report = describe(job, cfg, entries, trimmed, len(job.pre)-pre, len(job.post)-post)
        manifest = dict(
            schema_version="1.0", incident_id=incident_id,
            created_at=datetime.now(timezone.utc).isoformat(), sdk_version=__version__,
            app=dict(name="festival-shop", version=version, python=platform.python_version()),
            capabilities=["request", "db", "cache", "http_out", "clock", "rand", "auth"],
            config={k: getattr(cfg, k) for k in ("pre_window_s", "post_window_s", "ring_bytes",
                    "post_bytes", "post_max_requests", "max_package_bytes", "retention_bytes")},
            requests=[e.record.req for _, e in entries], trigger_req=job.trigger.record.req,
            events_sha256=digest.hexdigest(),
        )
        file.seek(0)
        file.truncate()
        try:
            with gzip.GzipFile(fileobj=LimitedWriter(file, cfg.max_package_bytes, limit),
                               mode="wb", compresslevel=5) as gz:
                with tarfile.open(fileobj=gz, mode="w|", format=tarfile.USTAR_FORMAT) as tar:
                    member(tar, incident_id+"/events.jsonl", size, event_lines(entries))
                    report_size = sum(map(len, report_chunks(report, entries, job.trigger.at)))
                    member(tar, incident_id+"/capture-report.json", report_size,
                           report_chunks(report, entries, job.trigger.at))
                    for name, obj in (("manifest", manifest), ("failure", failure)):
                        payload = orjson.dumps(obj)
                        member(tar, f"{incident_id}/{name}.json", len(payload), [payload])
            return file.tell()
        except PackageTooLarge:
            # Geometric batches bound retries even with thousands of small records.
            if pre:
                pre //= 2
            elif post:
                post //= 2
            else:
                raise
