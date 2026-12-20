# Speedthinking demo video · 2 minutes 52 seconds

Screen direction only. Reserve eight seconds for editing. Keep the same new inventory incident from checkout through fix comparison. Use only Festival Shop for the demo.

## Shot list

| Video time | Screen and action | Hold long enough to read |
| --- | --- | --- |
| 0:00–0:07 | Open on the Festival Shop winter blanket. Show the product, five in stock and quantity two. Brief overlay “Holiday sale · last five blankets”. | 5 in stock |
| 0:07–0:17 | Show Postman **B · Remove five blankets**. Keep the JSON body in view, send once and show the successful response. Return to the still-open shop. | WINTER-BLANKET, delta −5, HTTP 200 |
| 0:17–0:25 | Click **Checkout**. Show the 500. Switch to Speedthinking and briefly show the red checkout row, dependency sequence and live countdown. | Checkout 500 and Capturing |
| 0:25–0:38 | Retry checkout once. Send **E · Refresh stock cache** in Postman. Show stock 0, then click Checkout again on the same page. | Second 500, then handled 409 Out of stock. The original crash has disappeared. |
| 0:38–0:51 | Return to Workspace. Select **Issues** to show the first failure and merged retry, then **All** to show capture closure, upload and notification. | One new InventoryStateError, receipt verified, new incident ID |
| 0:51–1:04 | Match that ID to the object in the Mumbai S3 console. Crop to the object key and size. Use a small overlay “API Gateway → Lambda · registration and verification” and “Recorder → S3 · archive bytes”. | Same ID in the dashboard and incidents/<ID>.tar.gz |
| 1:04–1:30 | Open the incident's **Recording** tab. Follow Before → Trigger → After. Click the trigger and zoom into Request evidence and Dependency calls. Select the final checkout to show recovery. | Cache 5 versus SQLite 0, delivery HTTP call, zero rows updated, rollback, final 409. Briefly show Capture complete and Redaction applied if displayed. |
| 1:30–1:44 | Return to Workspace. Stop only the example services. Keep the stop command and transition to Offline in one shot, then reload the dashboard. | Festival Shop and Delivery offline together, S3 Readable, Finch Ready, same incident still listed |
| 1:44–2:09 | Reopen that ID. Choose **All 6 requests** and click **Replay incident**. Keep the click through the verdict continuous. Expand **Execution evidence** in Run results. | Matched, 33 calls consumed, 0 unused, 0 socket and SQLite attempts. Show Amazon S3, Finch isolation and matching expected/observed signatures. |
| 2:09–2:39 | Open **Compare fixes**. Run **Verify Candidate A**, then **Verify Candidate B** after A finishes. Hold both columns side by side. Highlight HTTP response first, then the cache check and verdicts. | Both return 409. A misses stale-key invalidation and diverges. B proposes cache deletion and passes all four checks. Resolved applies to the tested trigger and checks. |
| 2:39–2:47 | Hold the comparison and highlight the cache row. | Same 409, only B requests deletion of stale stock. |
| 2:47–2:52 | End on a held frame of the inventory comparison from this take. | Same HTTP response, different outcomes. Keep Speedthinking visible. |

## Set up off camera

1. Start Finch if stopped. Use separate terminals so the example can stop independently. In both, run the same AWS setup from the repository root using the project endpoint. See [Task 9 setup](task9.md#4-switch-both-processes). Start `uv run st dashboard` in terminal one. In terminal two use the commands below before starting the take. The demo defaults to five minutes of history and 20 seconds of post-capture. For full coverage start the shop five minutes before the first failure. The storefront becomes usable after 30 seconds.
   
   ```powershell
   Remove-Item Env:ST_PRE_WINDOW_S, Env:ST_POST_WINDOW_S -ErrorAction SilentlyContinue
   uv run st demo
   ```

2. Preload [Workspace](http://127.0.0.1:8100/), the private S3 console filtered to `incidents/`, and the two Postman tabs from [the collection](../examples/festival_shop/FestivalShop.postman_collection.json). Set the private admin token using [the setup instructions](task8.md#record-with-postman). Keep the delivery service on Normal. Wait until the recorder is ready.
3. Use a 16:9 capture. Hide browser profiles, desktop notifications, terminal history, authorization headers, tokens, signed URLs and account details. Record the AWS console separately if needed using the same ID. Keep the actual upload and replay evidence.
4. Prepare a clean third terminal containing only `uv run st demo --stop` for the shutdown shot. Do not run it until the upload is confirmed. Do not stop Finch or the dashboard.


## Operator cue strip

Start recording **before opening the shop**. The product read starts the pre-window clock. Open [Festival Shop](http://127.0.0.1:8000/) once. Leave quantity 2 and coupon empty. Never refresh the shop during the sequence.

| Order | Action | Expected |
| --- | --- | --- |
| A | Load product | 200 · 5 cached |
| B | Postman remove five | 200 · database change |
| C | Checkout | 500 · trigger within five minutes of A |
| D | Checkout again | 500 · repeat |
| E | Postman refresh stock cache | 200 · 0 in stock |
| F | Checkout once more | 409 · finish D–F within 20 seconds of C |

Use the post window to show the activity feed. Label any skipped wait with its actual elapsed time. Keep the incident ID visible across cuts. If the timeline misses a request, reset the example, refresh the private token and retake it. Avoid splicing different incidents together.

## Rehearsal gate

The earlier AWS browser rehearsal covered Missing ETA. Rehearse the six-request inventory sequence on AWS with both services stopped for replay before recording the final take. Confirm six requests, 33 calls, the matching signature and the two candidate results on that exact recording. Use actual values in the video. If timing runs long, shorten the final hold.

Keep the architecture accurate. The shop, dashboard and Finch run locally. AWS stores and serves the recording. Only the example services are offline during replay. The dashboard needs AWS access. The zero-attempt counters refer to the isolated worker. The candidates are registered builds and verification checks the trigger only. Do not imply live deployment of the fix or exact replay of concurrent scheduling.
