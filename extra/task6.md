# Task 6 log — M4 multi-request replay

**Implemented locally.** The real six-request Incident 3 archive matched 20/20 times against the same application instance and 1/1 in a fresh interpreter. Each interval consumed 33 recorded boundary interactions with zero unused events, detected connections or instrumented live dependency calls. The archive hash stayed unchanged. No new package or database was created during replay.

## Run the demo gate

From the project root in PowerShell, run the following. The test creates a temporary SQLite database and local spool. It uses the real ASGI shop and delivery mock without separate servers.

```powershell
Set-Location demo
uv run pytest tests/test_m4_incident3.py -v -s
```

For an existing archive in the demo directory, supply the path explicitly and run in a dedicated offline process.

```powershell
$file = Get-Item .\st_spool\ST-xxxxxxxx.tar.gz
uv run python -c "import asyncio, sys; from demo_app.main import app; from speedthinking.replay import replay; print(asyncio.run(replay(sys.argv[1], app=app, scope='interval')).model_dump_json(indent=2))" $file.FullName
```

Replace the example filename with a real incident ID. The default scope remains trigger. The in-memory single-request API remains available.

## Trace and evidence

Before changing the writer, a fresh Task 4-format archive confirmed six requests, one repeat and the counts below. The final tests generated a fresh archive with additive outcome metadata. Both windows were one second. Customer and admin tokens were issued outside the monitored interval. Recording began with a cold cache and five units of stock.

| Step | Phase | Expected and observed outcome | Calls |
|---|---|---|---:|
| A | pre | Product lookup returned 200. Cache miss, DB stock 5 and cache fill. | 3 |
| B | pre | Admin adjustment returned 200. Delta -5, one updated row and commit. | 4 |
| C | incident | Cache reported 5 while SQLite reported 0. Conditional update affected zero rows, rollback and InventoryStateError. | 9 |
| D | post | Checkout independently reproduced the same failure signature and rollback. | 9 |
| E | post | Admin refresh returned 200. Cache delete, DB read and cache set to zero. | 4 |
| F | post | Checkout returned 409 before the quote or transaction. | 4 |

The recorder masks the 409 detail. The trusted recording fixture checked out_of_stock. Replay checked status and JSON content class and reported status_only because no policy-kept body fields were available. For other normal responses, matching compares kept field names, types and values. Zero, false, null and absence are distinct.

The interval driver uses one application and a fresh inbound client, outbound client, mutable scope and strict cursor for each request. The driver closes the scope before resetting the token. Workers that inherited an earlier context cannot advance a later cursor. Reports keep trigger results separate from the overall verdict and identify unexecuted requests after the first mismatch.

## Verification

Ran `.\.venv\Scripts\python.exe -m pytest -q --tb=short -s` separately in core and demo. Core passed 120 tests. Demo passed 8, with the existing FastAPI telemetry deprecation warning. The repeatability runs are inside the test cases.

| Incident | Scope | Same process | Fresh interpreter | Calls per run |
|---|---|---:|---:|---:|
| 1 | trigger | 20/20 | 1/1 | 8 |
| 2 | trigger | 20/20 | 1/1 | 7 |
| 3 | interval | 20/20 | 1/1 | 33 |

Incident 3 elapsed milliseconds from the full suite, including archive reading and preflight, excluding interpreter startup and imports.

```text
24.291 23.701 22.984 25.566 24.014 23.560 24.249 24.952 23.874 23.850
23.966 23.882 24.884 23.916 24.262 23.802 23.935 23.983 23.839 23.271
Fresh interpreter 62.507
```

No failed repetitions or retries. Negative tests exercise unexpected exceptions in A and E, mutations across all phases, closed worker contexts, cookie isolation, cancellation and recovery, preflight rejection, and a stateful ASGI handler that requires an earlier request.

## Compatibility and limits

- Schema 1.0 adds an optional outcome object to each retained timing row. Legacy archives remain eligible for trigger replay. Interval replay rejects non-trigger failures without sufficient evidence using MISSING_REQUEST_OUTCOMES. No assignment of aggregate counts to individual failures.
- Preflight uses a single bounded archive read and groups validated events in memory. The interval limit is 4,096 requests in addition to the existing size and event caps. Monotonic start_s and completion_s offsets control overlap rejection. Equal timestamps are valid. Wall-clock timestamps do not determine overlap.
- Reproduction uses recorded dependency results. It demonstrates real handler execution in completion order and does not establish causal database or cache evolution, restore live state, verify a fix or recreate concurrent scheduling.
- The connection guard is process-wide and is not a security sandbox. The demo measured local test latency only. AWS integration and Finch remain separate milestones.
