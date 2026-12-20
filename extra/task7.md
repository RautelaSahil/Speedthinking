# Task 7 — Replay and verification

## Run a complete demo

Use the root environment in PowerShell. It includes the SDK and FastAPI. Run each command once, or choose a single incident.

```powershell
uv sync --frozen
uv run python -m examples.festival_shop.scenarios.experiment --incident 3
uv run python -m examples.festival_shop.scenarios.experiment --incident 2
uv run python -m examples.festival_shop.scenarios.experiment --incident 1
uv run python -m examples.festival_shop.scenarios.experiment --incident 4
```

The experiment creates an ignored experiment-* directory in examples/festival_shop with an archive, source snapshots and JSON reports. It uses the test fixtures and requires dev dependencies. The capture process exits and its database is removed before replay starts. No running shop or delivery service is needed. The fourth scenario introduces ArithmeticError in the application and only tests reproduction.

For a specific recording replace the folder below with the directory printed for incident 3. Keep the CLI pointed at trusted local source trees. The worker copies Python files from the import's top-level package and uses packages installed in its environment. Snapshot additional dependencies separately if needed.

```powershell
$run = "examples/festival_shop/experiment-fj_0x5gh"
$id = (Get-ChildItem $run -Filter '*.tar.gz').Name.Split('.')[0]
uv run st list --store $run
uv run st inspect $id --store $run --scope interval
uv run st pull $id --store $run
uv run st replay $id --store $run --source "$run/original" --app demo_app.main:app --scope interval
uv run st verify $id --store $run --source "$run/wrong" --app demo_app.main:app --checks examples/festival_shop --assert scenarios.incident3_assert:check
uv run st verify $id --store $run --source "$run/fixed" --app demo_app.main:app --checks examples/festival_shop --assert scenarios.incident3_assert:check --json
```

Pull copies the validated archive into incidents/ and refuses to overwrite. Default storage is ST_SPOOL_DIR or st_spool. CLI codes are 0 for Matched or Resolved, 1 for Diverged, 2 for Incomplete and 3 for JOB_ERROR. An unmatched dependency yields BOUNDARY_MISMATCH in verification. A clean response failing a business check yields ASSERTION_FAILED. Exceptions or invalid return values from a check are job errors.

## Interpreting results

| Scenario | Original | Wrong patch | Fixed trigger |
|---|---|---|---|
| Coupon expiry variant | Matched, 13 calls | Wrong discounted response | 200, 12 calls, unused rollback, proposed commit and stock cache update |
| Delivery ETA | Matched, 7 calls | Wrong error body | 502, recorded null ETA, no order write |
| Inventory | Matched, 6 requests and 33 calls | Stale cache retained | 409, zero rows updated, rollback and proposed deletion |
| Unseen arithmetic error | Matched, 6 requests and 33 calls | — | — |

Each comparison uses one archive. The source digest covers staged application Python files. The assertion digest covers the separate staged check package. These fingerprints identify inputs for comparison and cannot authenticate recording provenance. The guard counts Python socket connection attempts and sqlite3.connect calls. Guarded local replay is intended for trusted code only.

The coupon demo moves the late expiry check inside a transaction before commit. The capture test confirms unchanged stock and no orders after rollback. Only this demo explicitly enables generated order IDs. An exact prior four-byte random event in the same checkout must explain the ID. User IDs remain pseudonymized. The original eight-call recording still reproduces but cannot verify downstream order creation.

Verification only covers the trigger under recorded inputs. A proposed action expresses handler intent. The worker never commits to the shop database. Separate tests in test_live_fixes.py check all three corrected handlers against private SQLite databases and real cache instances. There is no reconstruction of concurrent scheduling or proof of a fix for all possible inputs.

## Dashboard integration

Use speedthinking.jobs.JobService with trusted mappings of build and profile names to Entry(root, module_reference). Call await service.run(incident, build, profile=profile) for verification or omit the profile for reproduction. Set scope="interval" for multi-request reproduction. Keep the CLI's explicit module references outside the browser contract. Each service admits one active job and one waiter. Provide a Store with list_ids and fetch when implementing AWS storage.

Report version 1 includes request outcomes, observed trace in execution order with archive sequence numbers, proposed operations with a null sequence, unused verification indices, checks, coverage and isolation. The trace display is capped at 2048 entries and marked truncated when needed. It intentionally excludes SQL parameters, raw assertion messages and application response bodies.

## Testing

From the repository root, run these in separate shells or use the directory flag.

```powershell
uv run --directory core python -m pytest -q
uv run --directory examples/festival_shop python -m pytest -q
```

Local results on Windows with Python 3.10.11 were 140 core and 15 demo tests passing. The demo suite emitted a FastAPI OpenTelemetry deprecation warning. Existing reproduction tests still achieved 20/20 plus one fresh interpreter match per incident.

## Finch

With a running Finch VM, build from the project root. Rebuild after changes to core. Source variants and checks are mounted per run.

```powershell
finch build -f sandbox/Dockerfile -t speedthinking-replay:task7 .
uv run python sandbox/smoke.py
$env:ST_TEST_FINCH = "1"
uv run --directory examples/festival_shop python -m pytest tests/test_task7.py -qs
Remove-Item Env:ST_TEST_FINCH
uv run --directory examples/festival_shop python -m scenarios.experiment --incident 3 --sandbox
```

Use --sandbox on st replay or st verify for container runs. The launcher never falls back silently.

### Verified run

Finch 1.19.0 on WSL 2 ran the image with Python 3.12.16. The smoke check passed for non-root execution, read-only input, no external network interface and no AWS environment variables. All four scenario tests passed again in Finch. These are repeats of four demo tests, not additional unique tests. If the shell predates the install, open a fresh PowerShell window. If the VM was stopped, use `finch vm start` before the commands above.

The local example is in examples/festival_shop/experiment-fj_0x5gh. A separate sandboxed run is in examples/festival_shop/experiment-3zigtpkx with ST-d770ae97.tar.gz and original.json, wrong.json and fixed.json. The example directories are ignored by Git. Regenerate them with the experiment command on a fresh checkout.

All three sandboxed reports match the independently computed archive SHA-256 `849a5f3f652cd9abe7d66a43fa15222a5146b45a434ce54b5d570c8eaafbdc6b`. Both patches returned 409. Only the correct one requested invalidation of the stale cache key. The incorrect patch failed stale_key_invalidated and the correct patch passed all four checks. All three reported zero socket and SQLite connection attempts.
