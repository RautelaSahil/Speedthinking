# Task 4 log — M2 local incident capture

Implemented locally against the [M2 plan](task4-plan.md). No package replay or AWS work is included.

## Run and inspect

From the demo directory run the integration tests with `.\.venv\Scripts\python.exe -m pytest tests/test_m2_incident2.py -q -s`. They use temporary SQLite and spool directories. No separate servers are needed.

For a persistent local demo, run `uv run uvicorn delivery_mock.main:app --port 9100` from demo. In another PowerShell terminal in demo, set `$env:ST_MODE = "record"` and run `uv run uvicorn demo_app.main:app --port 8000`. The demo reseeds its database by default. Use a separate ST_DEMO_DB path to protect existing demo data.

Log in, wait over 30 seconds so the intentionally excluded login leaves history, then warm the product cache. Set the delivery mock's /_fault mode to null_eta and submit an authenticated checkout. Expect HTTP 500. Wait 15 seconds plus assembly time. The recorder writes even without another request. Restore delivery mode to ok.

Inspect the latest local archive from demo in PowerShell.

```powershell
$file = Get-ChildItem .\st_spool\ST-*.tar.gz | Sort-Object LastWriteTime -Descending | Select-Object -First 1
$id = $file.Name -replace '\.tar\.gz$', ''
tar -tf $file.FullName
tar -xOf $file.FullName "$id/capture-report.json" | ConvertFrom-Json | Format-List
```

## Behavior

- Call configure and startup in the owning ASGI event loop and await aclose on shutdown. Explicit test sinks still take precedence. The demo no longer keeps an unbounded request list.
- The controller anchors each interval at receipt of the completed trigger. Earlier completions at the same instant are pre history. The post deadline is exclusive. A fitting 50th post request is included. Failures enter history even when publication is suppressed.
- The ring, active window, queue and worker share reference-counted charges. Each distinct record costs at least 512 bytes plus 64 bytes per owner. The 48 MiB default includes an 8 MiB staging reservation. A pending signature remains pinned until release. Successful publication starts a 60-second cooldown. Failure starts a 2-second backoff.
- One worker hashes and streams JSONL, TAR and gzip to a capped temporary file. If needed it halves retained pre batches before shortening post. The trigger is never trimmed. The report distinguishes observed, retained and trimmed record totals from separately tracked capture losses. Trimmed failures have aggregate signatures without dangling request links.
- The spool defaults to ./st_spool and can be changed with ST_SPOOL_DIR. Quota exhaustion rejects writes without deleting archives. Exclusive publication uses Windows rename or POSIX hard links. The deployment contract is one event loop and one writer per local spool.
- Use get_runtime_stats() from speedthinking.runtime for publication and failure counts, accounted peak, last package size and latency. Shutdown waits up to five seconds by default. A timed-out running write keeps its reservation until completion and may outlive the wait.

## Verification

Ran both project suites with `.\.venv\Scripts\python.exe -m pytest -q --tb=short -s`. Core passed 43 tests and demo passed 5. The demo still emitted the existing FastAPI telemetry deprecation warning.

One local run used a 250 ms pre-window and a 100 ms post-window. These timings include the post wait.

| Scenario | Compressed bytes | Trigger to publication | Peak accounted bytes | Faithful |
|---|---:|---:|---:|---|
| Null ETA with no follow-up traffic | 2,474 | 125 ms | 8,395,520 | Yes |
| Login included in pre history | 2,721 | 109 ms | 8,397,210 | No |
| Retry and recovery | 3,236 | 109 ms | 8,405,200 | Yes |

Tests cover idle finalization, suppressed failures, admission losses, budget release, blocked shutdown, quota rejection, collisions, partial write cleanup, trimming and privacy scans over decompressed members. The ring test submits 100 MiB of logical traffic under a 16 MiB accounted limit.

## Limits

Completion order cannot reconstruct concurrent scheduling. Complete reproduction inputs mean no known required loss, without guaranteeing reproduction. Quiet monitored windows can be complete. Short recorder uptime and post-only loss can leave reproduction inputs complete while interval completeness and faithful are false. Ledger overflow marks uncertainty. SHA-256 checks events against the manifest and does not authenticate the archive. Atomic visibility does not guarantee power-loss durability. Accounting excludes Python object overhead and worker scratch allocations. RSS and throughput remain unmeasured.
