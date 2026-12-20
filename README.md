# Speedthinking

Speedthinking records the requests and dependency calls around a failure. Open a saved incident, inspect the execution timeline, then reproduce it in Finch or compare candidate fixes against the recorded inputs.

## Run locally

From the repository root, install the Python environment and build the dashboard once.

```powershell
uv sync --frozen
npm ci --prefix dashboard/web
npm run build --prefix dashboard/web
```

For replay, start Finch and build the worker image from the same directory. Inspection works without Finch.

```powershell
finch vm status
finch build -f sandbox/Dockerfile -t speedthinking-replay:task7 .
```

Start Speedthinking with `uv run st dashboard` and open the [workspace](http://127.0.0.1:8100/). In another terminal, start [Festival Shop](http://127.0.0.1:8000/) and its background quote API with `uv run st demo`.

| Command | Effect |
| --- | --- |
| `uv run st demo reset` | Start or reset the example. Reload the shop and refresh any Postman token. |
| `uv run st demo --stop` | Stop both example services for offline replay. |
| `uv run st list` | List recorded incidents. |
| `uv run st dashboard --stop` | Stop the dashboard. |
| `uv run st dashboard --standalone` | Inspect local archives without loading an application integration. |
| `uv run pytest -q` | Run the core and example test suites. |

## AWS storage

The optional Mumbai backend uses API Gateway, a Python 3.12 Lambda and private S3 storage. Replay stays local. Follow the [manual SAM deployment and verification guide](extra/task9.md) to prepare credentials, deploy and select cloud mode. Leave `ST_SINK` unset for local use. The [benchmark notes](bench/README.md) describe the local measurements and opt-in AWS probe.

## Try a checkout failure

Follow [the inventory demo](extra/demo-video-plan.md). Load the shop, remove five blankets through Postman and check out before refreshing the cache. The quote API runs automatically.

Reset clears example orders, replenishes stock, empties the cache and restores delivery. The recordings in `st_spool/` and the history in `.st_dashboard/runs.json` survive reset.

## Project layout

- [core](core/) contains the recorder, replay engine and command line interface.
- [dashboard](dashboard/) contains the workspace API and web interface.
- [examples/festival_shop](examples/festival_shop/) contains both example services, the [Postman collection](examples/festival_shop/FestivalShop.postman_collection.json) and replay policies.
- [sandbox](sandbox/) builds the Finch worker from the SDK and locked dependencies. Registered application code is mounted for each run.

See the [walkthrough](extra/task8.md) for the six-request inventory incident, verification workflow and recording settings.
