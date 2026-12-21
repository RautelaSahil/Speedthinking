# Speedthinking

**Production bugs don’t take winter holidays.**

Speedthinking is a flight recorder for Python applications. It saves the requests and dependency calls around a failure so developers can reproduce the bug after the system recovers and test proposed fixes against the same evidence.

[Run locally](#run-locally) · [Reproduce the checkout failure](#reproduce-the-checkout-failure) · [AWS deployment](extra/task9.md) · [AI disclosure](#ai-disclosure)

## Idea and impact

During a holiday sale, Festival Shop shows **five winter blankets in stock**. Another transaction takes the last five. The database now says zero, but the cache still says five. A shopper tries to check out and gets a server error. By the time the on-call engineer investigates, the cache has refreshed and checkout correctly reports that the item is sold out.

For backend developers and incident responders, that brief disagreement is the evidence they need. Speedthinking preserves it so they can investigate without waiting for another shopper to encounter the bug.

## Built on AWS

The hackathon deployment runs in **Mumbai (`ap-south-1`)**. The recorder and dashboard run locally. AWS stores the recordings, and Finch runs the application code in isolation.

| Component | Role in Speedthinking |
| --- | --- |
| Amazon API Gateway | Exposes the incident registration, publication, listing and retrieval endpoints. |
| AWS Lambda and Boto3 | Issue temporary upload and download permissions, verify the uploaded size and SHA-256 digest, and publish the incident for discovery. |
| Amazon S3 | Stores redacted archives privately. The recorder uploads directly to S3. Conditional writes protect existing recordings from accidental replacement. |
| AWS IAM and Amazon CloudWatch | Scope the Lambda function’s access to storage and collect backend logs. |
| AWS SAM and CloudFormation | Define and deploy the backend from [template.yaml](template.yaml). |
| Finch | Runs the replay worker locally with container networking disabled. The host downloads and checks the archive before starting the worker. |

The [deployment guide](extra/task9.md) covers setup, verification and cleanup. The template includes a project-specific AWS account check. Review it before deploying to your own account.

## Design and usability

Start in **Workspace**. The activity feed shows what the shop is doing, when capture begins and whether publication succeeded. The dashboard distinguishes a reachable store from a confirmed upload. If a service stops responding, its last known activity remains visible as history.

| Dashboard view | What to look for |
| --- | --- |
| **Recording** | Select a request on the Before, Trigger and After timeline. Compare cached stock with SQLite and follow the failed update through rollback. |
| **Run results** | Check the reproduced exception, failure signature, recorded calls used and attempts to contact live dependencies. |
| **Compare fixes** | Run two registered builds against the same recorded checkout. Compare the HTTP response and the business checks side by side. |

## Execution

In an AWS-backed rehearsal, incident `ST-8c88cd7b` contained **four requests and 17 dependency calls**. The original code reproduced `InventoryStateError` in Finch with zero observed socket or SQLite connection attempts. The recording retained 147 seconds of the requested five-minute history. The dashboard labels this as partial history.

A separate checkout recording, `ST-7b6f887a`, shows why the comparison matters. Both candidate fixes returned HTTP 409. Only one asked the cache to discard the incorrect stock count.

| Check | Candidate A | Candidate B |
| --- | --- | --- |
| Returns an out-of-stock response | Passed | Passed |
| Updates zero rows and inserts no order | Passed | Passed |
| Rolls back the transaction | Passed | Passed |
| Requests removal of stale inventory | Failed | Passed |
| **Verdict** | **Diverged** | **Resolved** |

**Resolved** means the candidate passed the [declared checks](examples/festival_shop/scenarios/incident3_assert.py) for this trigger. Verification observes proposed writes without changing production data. Replay supports instrumented dependencies and does not reconstruct concurrent request scheduling.

## Run locally

Use Python 3.10 or later, uv, Node.js and npm. Local recording and inspection work without AWS credentials. Run these commands from the repository root.

```powershell
uv sync --frozen
npm ci --prefix dashboard/web
npm run build --prefix dashboard/web
```

For replay and fix verification, install Finch and check that its VM is running. If an initialized VM is stopped, run `finch vm start` before building.

```powershell
finch vm status
finch build -f sandbox/Dockerfile -t speedthinking-replay:task7 .
```

Leave `ST_SINK` unset for local storage. Start the two commands in separate terminals.

| Command | Open in your browser |
| --- | --- |
| `uv run st dashboard` | [Speedthinking Workspace](http://127.0.0.1:8100/) |
| `uv run st demo` | [Festival Shop](http://127.0.0.1:8000/) and its automatic background quote API |

## Reproduce the checkout failure

1. Import the [Postman collection](examples/festival_shop/FestivalShop.postman_collection.json). Copy the current demo token with `Get-Content -Raw .st_dashboard/admin-token.txt | Set-Clipboard` in PowerShell. Paste it into a private Postman environment variable named `adminToken` and select that environment.
2. **Open Festival Shop before adjusting inventory.** Wait for five blankets to appear. This first read fills the cache. Keep quantity at two and leave the coupon blank.
3. Send **B · Remove five blankets** once. Without refreshing the shop, click **Checkout**. Expect HTTP 500 and an incident detection notice in Workspace.
4. Within 20 seconds, retry checkout, send **E · Refresh stock cache**, then check out once more. Expect the final request to return HTTP 409.
5. Wait for publication. Open the new **InventoryStateError**. A clean run of this sequence captures six requests and 33 dependency calls.
6. Run `uv run st demo --stop` in a third terminal. Leave the dashboard and Finch running. Select all recorded requests and click **Replay incident**. Look for **Matched**.
7. Open **Compare fixes** and verify each candidate. Check the stale cache deletion row.

Festival Shop keeps up to five minutes of preceding history and captures 20 seconds after a trigger by default. The storefront becomes usable after about 30 seconds. For a full history window, start the shop at least five minutes before triggering the failure.

## Development and reset

| Command | Effect |
| --- | --- |
| `uv run st demo reset` | Restore stock, clear demo orders and cache, and rotate tokens. Reload the shop and update Postman. Saved recordings survive reset. |
| `uv run st list` | List recordings in the selected store. |
| `uv run st dashboard --standalone` | Inspect archives without loading an application integration. |
| `uv run st dashboard --stop` | Stop the dashboard. |
| `uv run pytest -q` | Run the Python test suite. |

Browse the [recorder and replay engine](core/), [dashboard](dashboard/), [Festival Shop example](examples/festival_shop/), [Finch worker](sandbox/), [AWS backend](backend/) and [benchmark notes](bench/README.md).

## AI disclosure

I used two AI assistants while developing Speedthinking.

- **Neon** helped me check the issues I identified and translate my observations into technical problem descriptions and implementation requirements.
- **Astra (OpenAI Codex)** helped me plan the architecture, write and debug code, build the dashboard, run tests, troubleshoot AWS and Finch, and prepare documentation and the demo.

I chose the project idea, directed the product decisions, reviewed the results and submitted the project.
