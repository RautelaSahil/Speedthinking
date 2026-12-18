# Task 4 plan — M2 local incident packages

**Status** — Revised proposal. No M2 implementation yet. Baseline rerun on the current checkout passed 27 core and 2 demo tests. The demo emitted one existing FastAPI telemetry deprecation warning.

**Acceptance** — The real festival-shop checkout raises the original Incident 2 TypeError. Without any further traffic, the recorder publishes exactly one readable `./st_spool/ST-<8hex>.tar.gz` containing its signature, explicit null ETA, ordered history and an honest account of what was captured. Reproduction from packages, concurrent execution replay, state restoration, AWS, CLI and Finch remain outside M2.

## 1. Integration and ownership

`STMiddleware → IncidentController.emit(record, failure) → bounded queue → assembler → LocalSink`

- Preserve synchronous RecordSink injection. In middleware select an explicit sink with `is not None` because an empty MemorySink is falsey. Remove the demo's hardwired middleware sink and unbounded `recorded_incidents` callback. Keep explicit MemorySink injection in tests. Standalone local recording uses the controller. Off and replay modes start no recorder timers, workers or writes.
- One ASGI event loop exclusively owns the ring, loss ledger, active incident, timer, cooldowns, counters and retention reservations. State transitions run without awaiting. One worker receives immutable jobs and returns bounded result notifications to the owner loop. It never modifies controller state. M2 supports one loop and one writer per spool. Do not queue unbounded cross-thread submissions.
- Runtime owns startup, reconfiguration and close. Cache version and spool settings outside request processing. Never perform compression, archive serialization, directory scans or file writes on the request path. Failures in recorder code must preserve responses, exceptions and dependency call counts.

| Setting | Default | Purpose |
|---|---:|---|
| ST_PRE_WINDOW_S / ST_RING_BYTES | 30 s / 16 MiB | Completed history |
| ST_POST_WINDOW_S / ST_POST_MAX_REQUESTS / ST_POST_BYTES | 15 s / 50 / 8 MiB | First limit closes the window |
| ST_MAX_PACKAGE_BYTES / ST_UPLOAD_QUEUE | 5 MiB / 1 | Compressed archive / pending jobs beyond the active worker |
| ST_COOLDOWN_S | 60 s | Per signature after successful publication |
| ST_SINK / ST_APP_VERSION | local / short Git SHA | Use unknown if version lookup fails |
| ST_RETENTION_BYTES | 48 MiB proposed | Shared accounted retention ceiling including reserved staging |
| ST_RETRY_COOLDOWN_S / ST_SHUTDOWN_TIMEOUT_S | 2 s / 5 s proposed | Failure backoff / maximum drain wait |
| ST_SPOOL_BYTES | 256 MiB proposed | Local disk quota, secondary priority |

Validate settings in config.py. Count invalid combinations and fall back safely. Resolve the spool from the launch directory, normally `demo/st_spool/`. Tests use temporary directories. The new defaults are starting points for measurement.

## 2. History, time and missing requests

Build ring.py and the middleware admission hooks first. Use an injectable monotonic clock for intervals and durations. Preserve wall-clock request start, completion and event timestamps separately for diagnosis. Record trigger observation time independently of exception time.

- **Retention** — Every finalized admitted request is eligible for history, including failures, cancellations, cooldown-suppressed failures and post requests. Trigger eligibility is a separate decision. Snapshot prior history before appending a new trigger to the ring. A trigger appears exactly once in its own package and remains eligible as history for a later incident.
- **Anchor** — T is the time the controller receives the finalized triggering record. Use completion order as observed by the controller, with a monotonically increasing ordinal for ties. Pre includes prior completions from T minus 30 s inclusive to the trigger exclusive. Earlier completions at the same clock tick precede the trigger by ordinal. Post includes subsequent completions from T inclusive up to, but excluding, T plus 15 s. At the exact deadline close the old window first and process the completion normally.
- **Overlap** — Retain monotonic start/end offsets and detect intersecting execution intervals, including requests crossing the trigger. Report overlap and known in-flight work at cutoff as limitations. Completion order does not establish causal or boundary-call order. Overlap alone is not proof of missing data.
- **Losses** — The existing 32-request admission cap only increments a lifetime counter. Add a bounded ledger containing monotonic time, fixed category and count, never request data. Track rejected admissions at start and completion with an active count so long-running omissions crossing a window are visible. Count each rejection once. Record other losses such as failed finalization and capacity eviction. For eviction, attribute loss to the original completion time. Ordinary age expiry is expected.
- **Bounds** — Prune on append and snapshot, even after idle periods. Reject oversized individual records without flushing useful history. Freeze relevant pre losses at trigger time and accumulate post losses until close. Expire unrelated entries. If the ledger fills, coalesce into bounded time buckets with an explicit uncertainty flag. Never infer exact counts from overflow or invalidate all future incidents.

## 3. Controller and publication lifecycle

Implement controller.py with a fake clock and scheduler for deterministic tests.

1. Open one post window on the primary middleware failure, including unhandled exceptions, reported exceptions and bare 5xx. Reuse the existing precedence and signature. Cancellation alone does not trigger.
2. Arm `loop.call_later` immediately. Check the deadline on every completion. Include the 50th post request if it fits, then finalize. Include an exact byte fit. Exclude an overflowing record from post, record the gap and close. It still enters normal history. A zero post window closes immediately.
3. During the window count same-signature repeats and retain bounded different-signature secondary failures and associated failures. Continue recording history. Generation checks and a single close transition prevent duplicate jobs from timers, completions or shutdown.
4. Transfer the snapshot to a bounded queue without waiting. Mark the signature pending while queued or writing. Suppress duplicate triggers while pending and count them. Other signatures can open a window once the previous one detaches. Cap signature bookkeeping and expire old entries.
5. On worker success start the normal cooldown at publication. On queue rejection, retention refusal, oversize, quota, assembly or write failure, count the specific cause and use only the short retry backoff. A later occurrence may retrigger. Never mark an unpublished incident successful.
6. On shutdown stop external admissions, cancel timers, then make one internal attempt to finalize an open window with a shutdown reason. Drain until the deadline. Abandon unstarted jobs with counters and report any running job as unfinished. A timeout bounds the wait, not an in-progress compression or filesystem call. Keep its reservation until completion. Ignore stale callbacks after reconfiguration and prevent a second writer racing a still-running worker.

## 4. Shared memory budget

A detached snapshot can retain about 24.25 MiB before metadata. With a live ring, open incident, queued job, running job and staging, independent caps allow roughly 96.75 MiB before object and serialization overhead. Shared references can lower this estimate.

- Reserve 8 MiB at defaults for 32 staging slots of 256 KiB. Charge each distinct finalized record once while any owner holds it. Track ownership across ring, open incident, queued and running jobs. Charge primary and associated failures, per-owner indexes and bounded metadata too. Transfer ownership without copying models. Release only on last reference, including rejection, worker error and shutdown paths.
- Enforce the shared ceiling at every acquisition, including opening and extending an incident. Preserve existing jobs. Reject a new incident or job that cannot fit, or stop post capture early with a loss reason. If history cannot admit a completion after eligible evictions, count that gap. Do not silently evict evidence from accepted jobs.
- Stream assembly with bounded scratch space. Track high-water accounted bytes separately from scratch buffers and measured RSS. The 48 MiB proposal cannot guarantee the 64 MiB RSS target. Calibrate approximate sizes against serialized fixtures outside the hot path and report actual measurements.

## 5. Package and fidelity contract

In assembler.py write four regular files under one generated ID directory using schema 1.0 with additive report fields. Serialize copies and preserve the original records.

| Member | Required contents |
|---|---|
| manifest.json | Matching ID, schema, UTC creation time, SDK/app/Python versions, capabilities, effective limits, ordered request IDs, trigger ID and SHA-256 over exact events.jsonl bytes |
| events.jsonl | One event per line, increasing package seq, pre/incident/post phases, original req, ord, fp, timestamps, errors and explicit null values |
| failure.json | Trigger ID, primary signature, type, sanitized frames, status, null message, repeat count and secondary failures |
| capture-report.json | Coverage, per-request timing and overlap, fidelity indicators, stop reason, loss categories, redaction counts, unique essential paths and limitations |

The digest checks event consistency with the manifest. It provides no archive authentication. Aggregate Task 3 metadata once per retained request. Account separately for omitted history without double-counting ledger and record losses.

| Report field | Decision |
|---|---|
| repro_inputs_complete | False for known or uncertain loss of trigger or relevant pre inputs, including essential redaction, incomplete records, admission loss or trimmed pre history. |
| interval_complete | False for incomplete operational coverage, early cutoff, capture loss or trimming in any phase. |
| faithful | Logical AND of both fields. Post-only loss can leave reproduction inputs complete while faithful is false. M2 emits no replay verdict. |

Report requested windows, recorder uptime within each window, actual stop time, earliest/latest retained completions or null, observed, retained and discarded counts by phase, and reasons for gaps. A fully observed quiet interval is complete. A short startup window is partial coverage. Keep the spec's conservative verdict rule for M3 unless explicitly revised.

If compression exceeds the cap, trim oldest whole pre requests in bounded batches, then newest post requests. Recompute IDs listed in the manifest, phases, sequence, hash and report after trimming. Never remove the trigger. If it alone cannot fit, count a failed publication and write no archive.

## 6. Local storage

In sinks.py create a private spool and exclusive temporary files in the destination directory with restrictive permissions where supported. Enforce quota on the worker, accounting for existing archives and temporary space. Reject and count excess writes without deleting evidence.

Close the complete temporary file before atomic no-overwrite publication. Use a filesystem primitive such as creating a hard link to the final name and then unlinking the temporary name on supported local volumes. Fail safely if unavailable. Never use check-then-replace. On collision regenerate the eight-hex ID and rebuild matching internal names and manifest with bounded retries. Clean owned temporary files after failures and abandoned files at exclusive startup. Atomic visibility does not guarantee survival of a power failure.

## 7. Test-first implementation and exit checks

| Order | Tests | Required evidence |
|---|---|---|
| 1 | test_ring.py | Feed 100 MiB through a 16 MiB ring, verify the cap on every insert, representative accounting within ±20%, idle expiry, cutoff ties, oversize rejection and snapshot stability. |
| 2 | test_controller.py | Suppressed failures retained, overlap flagged, losses inside and outside windows, ledger overflow, quiet vs dropped traffic, exact deadlines, 50th request, byte boundaries and one publication when timer and completion race. |
| 3 | Worker lifecycle | Saturate queue and shared budget with a blocked worker. Verify responsive requests, released reservations, failed-write retrigger, successful cooldown, bounded shutdown, late completion and restart. |
| 4 | test_package.py | Independently parse all four members, check ordering, nulls, digest and fidelity combinations. Force trimming with incompressible data. Test collision, quota, interrupted writes, temporary cleanup and recovery on the next job. |
| 5 | test_privacy.py | Reuse raw and encoded canaries across snapshots, all decompressed members and recorder logs. Assert expected events exist. Include essential loss, excluded login, suppressed messages and key-material checks. |
| 6 | demo/tests/test_m2_incident2.py | Use seeded temporary SQLite and the real app with a mock delivery service. Issue a token outside capture. Establish full pre coverage using a short configured window, warm the cache, inject null ETA and trigger checkout. Wait for a real short timer with no further requests. Verify one faithful archive and unchanged TypeError. |

Repeat the demo with a recorded login in pre. Preserve the incomplete login record without credentials and require both completeness flags false. Separately retry checkout, generate a different failure and restore delivery to validate post ordering and secondary counts. Force post-only loss and require complete reproduction inputs with incomplete interval coverage.

Run both suites in their existing environments. Record measured test results, archive size, trigger-to-publication latency, retention high-water mark, observed limitations and a local inspection command in `extra/task4.md` after implementation.
