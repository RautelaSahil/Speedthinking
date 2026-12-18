# Task 5 plan — M3 deterministic replay from local packages

**Status** — Proposed for review. Implementation pending.

**Acceptance** — Record one faithful M2 archive each for Incident 1 and Incident 2. Replay each unchanged archive 20 times through the real festival-shop checkout. Require 20/20 Matched per incident, the expected application signature, zero divergences, zero unused trigger boundary events and zero connection attempts. Prove the handler actually ran.

## 1. Scope and starting point

- Keep the Python 3.10-compatible core and demo environments. Recheck the Task 4 baseline of 43 core and 5 demo tests.
- Reuse Event, FailureInfo, ReplayCursor, ReplayReport, ASGITransport, ReplayTransport and the socket guard. Preserve the existing in-memory replay API. Add a local archive entry point taking a path and an explicitly supplied app.
- M3 runs only the trigger request. Validate the complete archive and report skipped pre/post IDs and counts explicitly. A match applies to the trigger only. Use fixtures with a quiet, fully monitored pre-window and no post traffic for the 40-run gate. Never claim history reproduction. Defer known history-dependent scenarios to M4.
- Keep the spec's conservative fidelity gate. A post-only loss still yields Incomplete when faithful is false. Include both M2 completeness indicators and the reason in diagnostics. Complete inputs alone cannot establish a match.
- Exclude Incident 3 sequence replay, AWS, fix verification, live state restoration, CLI polish and Finch. Describe execution as local replay with a network guard.

## 2. Implementation order

### A. Test fixtures and package reader — core/speedthinking/package.py

Use actual M2 output from LocalSink. Independently mutate copies for negative tests. Read without extraction. Enforce local caps on compressed bytes, expanded stream, metadata, line size and event count independent of untrusted manifest settings. Stop as soon as a cap is breached.

1. Require exactly four unique regular files under one ST-<8hex> directory. Reject links, traversal, duplicate paths, unexpected members, malformed JSON and unknown schema majors. Never import code or select an app from the archive.
2. Verify the SHA-256 of exact events.jsonl bytes, including newlines. Cross-check directory ID, manifest, failure request, trigger, phases, request order, global seq, per-kind ord and event fingerprints. Preserve order as written. Do not sort malformed recordings into validity. Check the current recorder's ordinal convention against real fixtures.
3. Validate required argument and result schemas by operation. Distinguish missing keys from explicit null, zero, false and empty rows. Detect contradictory capture flags, incomplete events, truncated payloads, missing trigger data and unsupported recorded errors before execution. Preserve Task 4 secondary failure metadata separately from the primary signature.
4. Return a validated trigger record with coverage and scope metadata. Surface malformed, unsupported or incomplete input with a precise non-sensitive reason and no application execution. A checksum verifies event consistency only.

### B. Shared matcher and replay scope — replay.py, runtime.py and adapters/http.py

Move the cursor binding out of the HTTP-specific adapter into a shared replay context. Keep one strict ordered cursor across all six boundary kinds for each request. Request, response and exception events describe the envelope and expected outcome. Never return an application exception as a boundary result.

Compute (kind, op, fp) from the actual handler call, using the recorder's canonical types and SQL normalization. Advance only on a match. Preserve the first mismatch even if application code catches an exception or cleanup runs. Reject extra, skipped, reordered and unused calls. Diagnostics contain the request ID, cursor, operation and fingerprints without raw arguments or secrets.

The existing Replayer calls configure(mode="replay") and later restores only the mode. Task 4 configure can stop an active IncidentController and retire the HTTP client. Use a scoped dependency override and a replay-owned client instead. Restore context tokens and close only owned resources on success, divergence, exception and cancellation. Missing replay context must fail closed. The socket patch is process-wide, so run replay offline in a dedicated process for the demo and reject overlapping guarded runs. Test that existing runtime configuration, client, sink and controller remain usable.

### C. Replay adapters — core/speedthinking/adapters/

| Adapter | Contract |
|---|---|
| ReplayClock | Match now and monotonic independently in global call order. Return recorded floats without consulting live time. |
| ReplayRand | Match random and hex including nbytes. Return recorded values without generating replacements. |
| ReplayAuth | Match has_token and reconstruct AuthResult from recorded outcomes and allowed claims. Inject the constant dummy bearer header only when had_auth is true. Never decode a JWT or require a secret. |
| ReplayDb | Match normalized SQL and ordered parameters. Return fresh rows or exact rowcount. Consume begin, commit and rollback in order. Preserve the original divergence during transaction unwinding. Never open SQLite. |
| ReplayCache | Match get, set and delete, including key, value and float TTL. Distinguish misses from cached zero. Return fresh copies. Perform no real cache mutation. |
| ReplayTransport | Reuse the existing replay argument builder. Preserve status, JSON and null ETA. Explicitly map supported recorded dependency exceptions to safe local constructors. Never dynamically import recorded types or fall back to the network. |

Do not reapply HMAC to already sanitized inputs. Test ID equality across auth and SQL with a fresh process key. Some handler-generated values, such as an order ID independently pseudonymized at INSERT, cannot be reconstructed by assuming the process key is available. Flag unsupported transformations as Incomplete when identifiable. Never copy expected parameters into the actual call to force a match. Both target incidents fail before order insertion, so cover transaction, write and randomness paths with independent adapter tests.

### D. Real handler execution and verdicts — replay.py

Drive the recorded method, safe relative path, allowlisted headers and sanitized body through the real ASGI app. Recalculate content length. Skip production startup, DB seeding and recording hooks. Keep the network guard active throughout execution and restore it in finally. Capture the actual exception and compute its signature from application frames. For bare 5xx responses use the existing path/status signature helper. Unsupported handled-exception evidence must never become a fabricated match.

| Result | Rule |
|---|---|
| Incomplete | Required input is invalid, missing, unsupported or unfaithful. Report the specific cause and whether execution started. |
| Diverged | A valid capture was executed but a call mismatched, events remained, a real dependency was attempted, or the expected failure was absent or different. Include a reason even for signature-only mismatches. |
| Matched | The handler reproduced the expected signature, all scoped boundary calls matched and were consumed, the capture is faithful and no real dependency or socket was attempted. |

Resolved belongs to later fix verification. A normal 200 response during reproduction is Diverged. Keep blocked attempts visible even if the handler catches the guard exception.

## 3. Acceptance tests

1. **Package reader** — Round-trip an M2 archive. Corrupt its checksum, version, order, membership, trigger references and result shapes independently. Recompute checksums for structural tests. Include oversized input, missing ETA versus null, excluded login, trimmed history and post-only loss.
2. **Strictness** — Change one argument, reorder two boundary kinds, remove a call, append a call, return success, change the failure location and catch a blocked network attempt. Verify the first mismatch and no false Matched verdicts. Retain M0 HTTP tests. Replace the old missing-DB-adapter expectation with a successful recorded DB replay and an explicit missing-context test.
3. **Incident 1** — Seed WINTER25 and capture a quote that crosses expiry. Verify t0 < expires_at < t1 and the handler raises DiscountExpiredError after the quote. The early and late failures share a function-level signature, so verify both clock reads and quote consumption. Use a controlled recording clock for deterministic tests. No replay sleeps.
4. **Incident 2** — Capture a successful quote containing eta_days=null. Require the real int(None) conversion to raise TypeError. Use the full authenticated app, temporary SQLite, cold cache and a test token issued outside recording. Use the same clean setup for Incident 1. Allow sufficient monitored uptime before each trigger.
5. **Isolation and repeatability** — Close recording resources, remove access to the test database and make real dependency implementations fail if touched. Replay the same two archived files 20 times each with new cursors and clients, including a fresh interpreter run. Assert no shared mutable results or state leaks, zero connects and no new incident files. Check that only the application can produce the target failure.
6. **Handoff** — Run both full pytest suites. Document exact commands, measured verdict counts, latency, boundary counts, remaining limitations and scope in extra/task5.md. Record failures individually. Do not count retry successes toward the original 20-run gate.
