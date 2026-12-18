# Task 5 log — M3 deterministic replay from local packages

**Implemented locally.** The acceptance run matched 40 of 40 same-instance replays and 2 of 2 fresh-interpreter replays. Each verdict covers the trigger request only. Both fixtures used the full festival-shop FastAPI checkout and real M2 LocalSink archives.

## Run it

From the repository root in PowerShell, use the existing project environments.

```powershell
Push-Location core
.\.venv\Scripts\python.exe -m pytest -q --tb=short -s
Pop-Location
Push-Location demo
.\.venv\Scripts\python.exe -m pytest -q --tb=short -s
Pop-Location
```

To run only the 40 + 2 gate, use the following command in `demo/`. It creates two temporary archives, removes access to the recording database and runs both incidents without external services.

```powershell
uv run pytest tests/test_m3_replay.py -v -s
```

To replay an existing local incident, run the following in `demo/` in a separate process. Choose a faithful checkout archive. The example selects the most recent archive in the local spool. Use the same delivery URL setting as the recording because the outbound URL participates in matching.

```powershell
$file = Get-ChildItem .\st_spool\ST-*.tar.gz | Sort-Object LastWriteTime -Descending | Select-Object -First 1
uv run python -c "import asyncio, sys; from demo_app.main import app; from speedthinking.replay import replay; print(asyncio.run(replay(sys.argv[1], app=app)).model_dump_json(indent=2))" $file.FullName
```

The async API accepts exactly one of `app=` or a synchronous `app_factory=`. Supply a replay-safe app directly or construct it under the guard via a factory. Imports and initialization performed before the call cannot be guarded retroactively. The existing `Replayer(app).replay(record, failure)` API remains available.

## Verification

| Suite | Baseline | Final |
|---|---:|---:|
| Core | 43 | 105 |
| Demo | 5 | 7 |

The demo retained the baseline FastAPI OpenTelemetry deprecation warning. The 42 replay attempts are inside the two parametrized demo tests. They are not an additional 42 pytest cases.

| Incident | Handler failure | Calls consumed per run | Same instance | Fresh interpreter |
|---|---|---:|---:|---:|
| 1 | DiscountExpiredError at the second expiry check | 8 | 20/20 Matched | 1/1 Matched |
| 2 | TypeError at the null ETA conversion | 7 | 20/20 Matched | 1/1 Matched |

Each run consumed every trigger boundary event with zero divergence, zero blocked socket or SQLite connection attempts, and no calls to instrumented real dependencies. Both archives remained byte-for-byte unchanged. No new incident files or shop database appeared. The first complete gate passed without retries. The results below are from a second full run after additional validation and cleanup tests. There were no failed repetitions in either gate.

### Per-run wall times in milliseconds

Measured around the async replay call, including package validation and client setup. Child interpreter startup and imports are excluded. These are local test measurements, not production performance estimates.

- Incident 1 — 19.300, 23.437, 22.012, 18.055, 18.406, 17.375, 18.043, 18.110, 20.438, 20.258, 20.458, 21.494, 18.187, 20.796, 17.986, 16.792, 20.462, 19.537, 20.120, 19.462. Fresh interpreter 37.111.
- Incident 2 — 19.214, 18.563, 18.251, 18.191, 17.840, 23.989, 19.846, 18.914, 18.646, 16.941, 19.645, 17.386, 26.940, 24.893, 20.757, 24.660, 23.460, 17.614, 17.017, 16.987. Fresh interpreter 41.139.

## Implementation and interpretation

- The tests seed temporary SQLite, issue a token outside capture, start with a cold cache and use quiet 20 ms pre and post windows. The controlled recording clock returns 1000.0 and 1002.5 around coupon expiry 1001.0. The second incident uses an explicit null delivery ETA. Both handler failures precede order insertion. Randomness, transactions, errors, rollback and cache writes also have independent adapter tests.
- The reader consumes the four M2 USTAR members without extraction. Local ceilings are 5 MiB compressed, 64 MiB expanded, 48 MiB per member, 8 MiB per metadata document, 256 KiB per JSONL line, 100,000 events and 32 JSON container levels. Event checksums provide consistency checking only.
- Preflight rejects structurally invalid, unfaithful or unsupported recordings before calling the factory. A missing ETA and an explicit null have different meanings. Bare HTTP 5xx responses use the path/status signature. A terminal exception takes precedence over a preceding 500 response and associated reports. Primary handled reports are unsupported. The report lists skipped request IDs and completeness flags.
- A context-local override bypasses recording and gives all six adapters one ordered cursor. The first mismatch remains authoritative after cleanup or caught exceptions. Cancellation restores the host client, controller and guards. A separate test verified live recording before and after replay.
- Newly captured application frames have a compiled-code digest and failing instruction offset. When these match, the report marks location_verified. An equal Git version or two unknown versions never prove code identity. Older archives without frame markers and different compiled versions can match at signature and boundary level without location verification. Different failures in the same function can be indistinguishable in that case.
- The guard temporarily patches Python socket connect/connect_ex and sqlite3.connect process-wide. Run offline with no concurrent host traffic. It cannot prevent all real I/O, including previously imported aliases, other drivers, existing connections, file access and subprocesses. This is local replay with a network guard, not a security sandbox.
- M2 stores token presence and the verification outcome, not original bearer syntax. Its cache cannot distinguish a miss from a stored null. Replay cannot restore absent distinctions. Generated pseudonymized order INSERT identifiers cannot be reconstructed safely from the available metadata and are rejected. Unmapped dependency errors yield Incomplete.
- Full pre/post execution and Incident 3 are Task 6. Fix verification, the CLI, cloud integration and Finch remain separate milestones.
