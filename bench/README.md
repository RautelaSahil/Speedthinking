# Local and AWS benchmarks

Run at the repository root. The local test uses a fresh Uvicorn shop on a loopback port, a temporary SQLite database seeded with ten million units, an in-process ASGI delivery dependency and a dedicated cache per sample. The load client is a separate process. The default is three paired samples with alternating order, a three-second warm-up, 30 seconds of load and 32 clients. Each client cycles through seven reads and three checkouts. Reported RPS includes draining the last in-flight requests. Latencies include every response. Check errors before comparing modes.

```powershell
uv run python bench/loadgen.py --repeats 2 --output bench/local-results.json
```

[Local measurements](local-results.json) are from this Windows development machine. Use the raw samples for p50, p95, p99, HTTP status counts and peak process RSS. RSS includes warm-up. Ring payload is sampled every 100 ms. These figures are a short local comparison under development load, not a production capacity estimate.

| Mode | Median requests/s | Median peak RSS | Largest sampled ring | HTTP errors |
| --- | ---: | ---: | ---: | ---: |
| Off | 38.93 | 55.13 MiB | 0 | 0 |
| Local | 35.83 | 73.04 MiB | 2,428,776 bytes | 0 |

The two paired samples measured 7.95% lower throughput and 17.91 MiB additional peak RSS. The high absolute latencies and short run count warrant a repeat on an idle system. These successful checkouts did not exercise incident uploads.

## After manual deployment only

Load the [AWS environment](../extra/task9.md) first. The following commands can create real S3 objects and incur charges. The load test enables the real AWS sink on the third leg. It is intended to exercise healthy requests. Unexpected failures can produce uploads. The isolated probe always uploads one fresh synthetic six-request recording and uses a temporary folder.

```powershell
uv run python bench/loadgen.py --aws --output .st_dashboard/cloud-results.json
uv run python -m bench.cloud_probe --upload-synthetic
```

Pause dashboard polling for the probe by closing all dashboard tabs. The probe paces API calls at least 550 ms apart. It reports registration through acknowledgment, first-page discovery, and fresh download with validation. It excludes the application's pre/post window and stops on errors. Record throttling separately. Reopen the dashboard to measure normal notification delay from a real checkout. Avoid live customer data.

For repeatability use `uv run pytest -s examples/festival_shop/tests/test_m3_replay.py examples/festival_shop/tests/test_m4_incident3.py`. These repeat checks use local guards. For isolated verification set `$env:ST_TEST_FINCH='1'`, run `uv run pytest -q examples/festival_shop/tests/test_task7.py backend/tests` and remove the flag afterward. The backend tests use simulated S3 even with Finch enabled.
