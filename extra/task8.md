# Task 8 — Local dashboard and Festival Shop

## Open the dashboard

Use PowerShell from the repository root. The dashboard runs independently of the two shop processes. It serves the compiled UI and management API at http://127.0.0.1:8100. Finch must be running for new jobs. You can still inspect recordings and saved results without it.

For a fresh checkout with Python, uv, Node/npm and Finch installed, prepare once. The existing development workspace has already been built.

```powershell
uv sync --frozen
npm ci --prefix dashboard/web
npm run build --prefix dashboard/web
finch vm status
finch build -f sandbox/Dockerfile -t speedthinking-replay:task7 .
```

On Windows run `finch vm init` for a missing VM, or `finch vm start` if stopped. Rebuild the image after SDK changes. In the existing workspace the Task 7 image supports these recordings. The dashboard uses the updated host-side queue and digest checks.

Start the dashboard in one terminal if it is not already running.

```powershell
uv run st dashboard
```

Use another terminal for the shop and delivery service. Ctrl+C in this terminal leaves the dashboard available. Each start resets only the dedicated local demo database and cache and creates a fresh signing key. Avoid running two shop instances against the same state folder.

```powershell
uv run st demo
```

Open [Speedthinking](http://127.0.0.1:8100/). The workspace shows the shop, its dependencies, the local archive directory and the Finch image. Recent incidents open the inspector. The shop and delivery links lead to independent applications. The dashboard polls service health every three seconds, checks the image every 20 seconds and watches for new archives every two seconds. A readable directory and a locally available Finch image are separate checks. Actual replay results appear in Run results.

To demonstrate offline replay, wait for the recording to appear, then run `uv run st demo --stop` from the root. Both services should go offline. Select the recording and click **Replay incident**. Run `uv run st demo reset` to start a fresh shop and delivery service in the background. To shut down Speedthinking separately, use `uv run st dashboard --stop`.

## Reset between takes

Run `uv run st demo reset` from the repository root. This works with the example running or stopped. When the services are running, their launcher replaces both processes and keeps the same terminal. On a cold start they run in the background. Use `uv run st demo --stop` to close them.

Reset restores five blankets, clears the demo orders and cache, rotates the signing key and admin token, and returns delivery to Normal. The dashboard, saved recordings and run history stay in place. Wait for any incident you plan to use to appear before resetting. Reload the shop page and refresh the private Postman admin token. The recorder needs the full pre-window after startup, which defaults to 30 seconds.

## Record a dependency failure without Postman

1. Open the [delivery service](http://127.0.0.1:9100/) and select **Missing ETA**. The preview sends a real quote request. Check for HTTP 200 and a null estimate.
2. Open [Festival Shop](http://127.0.0.1:8000/) in a fresh session. After the stock read completes, check out with quantity 2 and a blank coupon. The shop should return 500.
3. Restore **Normal** on the delivery page. The **Slow response** option delays a quote by two seconds. A delay alone does not guarantee a failure.
4. After the default 15-second post-window, open the TypeError notification in Speedthinking. Show the recorded delivery response, then stop the example services and replay. The original should match, Candidate A should fail its business check and Candidate B should pass.

## Where the configuration lives

The root uv environment installs the SDK from core and registers the dashboard and example commands. The local provider in `examples/festival_shop/integration.py` supplies service URLs, allowed fields, application builds and verification policies. The browser can select registered builds only. For an archive-only session, start `uv run st dashboard --standalone` with the dashboard stopped. This skips the provider and uses `./st_spool` or the directory specified by `ST_SPOOL_DIR`. It does not offer replay without registered code.

## Record with Postman

1. Import examples/festival_shop/FestivalShop.postman_collection.json into Postman. Use a private local environment value named adminToken. After starting the shop, copy the short-lived token using the command below. Keep the value local. Do not share it in a collection or video.
2. Open http://127.0.0.1:8000. The page waits for the full pre-window after server startup before reading stock once. Wait for **5 in stock at page load**. Leave quantity at 2 and the coupon blank.
3. Within 30 seconds of the first stock read, send B in Postman to subtract five. Click Checkout once to produce the first 500.
4. Within 15 seconds of the first failure, click Checkout again, send E in Postman to refresh the cache, then click Checkout once more to get a handled 409. Do not reload the storefront. For more time, set ST_POST_WINDOW_S before launching the shop.
5. Wait for the post-window to finish and allow two more seconds for discovery. Open the notification in the dashboard. For the exact demonstration check six requests and 33 calls. A missing request means the manual actions may have fallen outside the window.
6. Run `uv run st demo --stop`. Select **Replay incident** with all requests. Confirm Matched, 33 calls consumed, zero unused and zero connection attempts. The original application code runs inside Finch. The guard counters describe instrumented socket and SQLite attempts.
7. In **Compare fixes**, select **Verify Candidate A**, wait for completion, then **Verify Candidate B**. Both verify only the original trigger. Both return 409. Candidate A omits cache invalidation. Candidate B requests deletion of the stale key and passes all four checks. The worker reports proposed effects under recorded inputs. The checks do not establish future database or cache state.

```powershell
Get-Content -Raw .st_dashboard/admin-token.txt | Set-Clipboard
```

The customer credential stays in page memory. Reload the storefront after its 15-minute lifetime. Reset the example and refresh the private Postman admin value before another take. Run each scenario separately to avoid mixing intervals.

## Create additional real recordings without Postman

These opt-in commands run isolated application fixtures using a disposable database and a mock delivery service. They publish only a new archive to the dashboard's local store. The dashboard still runs the code in Finch for each replay or verification. The coupon fixture uses the late-expiry variant from Task 7. The fourth fixture intentionally has no verification policy.

```powershell
uv run python -m examples.festival_shop.capture 1
uv run python -m examples.festival_shop.capture 2
uv run python -m examples.festival_shop.capture 3
uv run python -m examples.festival_shop.capture 4
```

## Implementation and validation

- LocalStore orders summaries by UTC package creation time and incident ID. The default path is st_spool at the project root. For older checkouts, move existing recordings from demo/st_spool into that directory with the servers stopped, keeping both copies if any filenames conflict. To isolate a new recording session, set ST_SPOOL_DIR to the same absolute directory in both terminals before launch.
- The dashboard projects approved operation fields, stages builds at startup, accepts registry keys and checks staged hashes after queueing. Restart the dashboard after source edits. Each process supports one active job and one waiter. Run history uses .st_dashboard/runs.json with 50 terminal entries. The UI never substitutes a local run for a missing Finch worker.
- Run both suites with `uv run pytest -q` at the root. The Vite production build passed. Checked the dashboard in Chrome at 1280 × 720 and 1440 × 900.
- Dry run ST-b7fef3d6 started from an empty inbox. HTTP requests equivalent to the Postman actions produced 200, 200, 500, 500, 200 and 409. The initial two Finch jobs failed without a specific cause in the worker output. A repeat passed. The dashboard now allows 60 seconds for a worker. After restarting the dashboard the saved history remained available, and a fresh full comparison again produced Matched, Diverged and Resolved with zero socket and SQLite attempts. The Postman collection itself was checked as JSON. The live command sequence and replay submission were driven through the APIs.
- This milestone is desktop-only and uses local storage. AWS deployment, benchmarks and submission recording remain Task 9.
