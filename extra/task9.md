# Task 9 · Manual AWS deployment

The operator deploys from the repository root. The dashboard, shop, delivery service and Finch stay on the laptop. Only the contents of backend/src go to Lambda. The API registers uploads and verifies staged bytes. The browser never receives a presigned URL or the application key.

## 1. Prepare the machine

Use a fresh **Windows PowerShell** terminal in the repository root. Use a separate private terminal for the guided prompts. Keep screen recording, clipboard history and clipboard sync off while handling secrets. Do not share AWS credentials, the signing secret, SAM config or the encrypted key file.

```powershell
$env:Path = "$env:LOCALAPPDATA\Programs\Amazon\AWSCLIV2;C:\Program Files\Amazon\AWSSAMCLI\bin;$env:Path"
uv sync --frozen
npm ci --prefix dashboard/web
npm run build --prefix dashboard/web
sam validate --lint -t template.yaml --region ap-south-1
finch vm status
finch build -f sandbox/Dockerfile -t speedthinking-replay:task7 .
uv run python sandbox/smoke.py
```

The installed workspace already has its frontend and worker built. Use `finch vm start` if stopped. Lambda uses Python 3.12 arm64 and the runtime SDK. No Docker or SAM build step is needed. Check that backend/src contains only the handler and no local config, recordings or credentials. Git ignores do not control deployment packaging.

## 2. Prepare two independent keys

Run once in a private helper terminal on your own Windows account.

```powershell
.\scripts\aws.ps1 -Prepare
```

The helper keeps two random SecureStrings encrypted for your Windows account in `%LOCALAPPDATA%\Speedthinking\mumbai-v1.xml`. Repeating Prepare reuses the same file. Keep it available. The application uses the first key. Lambda receives its SHA-256 digest and a separate ticket signing key. A compromised API key can still request tickets. This single-user model does not implement user isolation.

## 3. Deploy manually

Run the following block together in the deployment terminal. Stop if the profile has expired. Sign in privately with `aws login --profile default` and repeat the identity check. Target only project account 437441167894 in Mumbai. Never use the management account.

```powershell
& {
    $account = aws sts get-caller-identity --profile default --region ap-south-1 --query Account --output text --no-cli-pager
    if ($LASTEXITCODE -ne 0 -or $account -ne '437441167894') { throw 'Unexpected AWS account. Stopped.' }
    sam deploy -t template.yaml --guided --region ap-south-1 --profile default --stack-name speedthinking
}
```

Keep the stack name and region. At each private parameter prompt use the matching command **in the helper terminal**, paste into the SAM prompt and clear the clipboard immediately with `Set-Clipboard -Value ''`.

| SAM prompt | Helper command |
| --- | --- |
| ApiKeySha256 | `.\scripts\aws.ps1 -Copy ApiKeySha256` |
| TicketSecret | `.\scripts\aws.ps1 -Copy TicketSecret` |

Enable change confirmation and rollback, allow creation of the required IAM role after review, and decline saving configuration. SAM may warn about missing gateway authorization. All four routes enforce the application key inside Lambda. Review the changeset for the HTTP API, function, role, log group, private bucket and bucket policy. Decline unexpected changes. SAM can also create a managed artifact bucket. Billing depends on usage. Throttling and expiration do not cap charges.

Keep the ArchiveBucket name privately for inspection and cleanup. Share only the **ApiUrl** value. It should resemble `https://abc123.execute-api.ap-south-1.amazonaws.com`. Do not paste the whole deploy output.

## 4. Switch both processes

Wait until any active incident finishes. Stop both launchers before switching. An existing supervisor retains its environment across a warm reset.

```powershell
uv run st demo --stop
uv run st dashboard --stop
```

Replace the URL below with the verified stack output in **each terminal**. Never point the helper at another person's API. Use a fresh test spool for cloud evidence. Keep both paths identical.

```powershell
.\scripts\aws.ps1 -ApiUrl 'https://REPLACE.execute-api.ap-south-1.amazonaws.com'
$env:ST_SPOOL_DIR = Join-Path $PWD '.st_dashboard\aws-session'
```

In terminal 1 run `uv run st dashboard`. In terminal 2 run `uv run st demo`. For CLI actions load the same environment in a third terminal. Open [Speedthinking](http://127.0.0.1:8100/) and check Amazon S3, Mumbai, last sync and the recorder's upload counters. Existing local archives are never imported. The separate Delivery service controls the response mode.

### Troubleshooting Missing ETA

Use the same AWS helper settings in both terminals. The shop and dashboard print a destination fingerprint on startup. They must match. A warm reset keeps the existing supervisor's environment. Stop and restart both services to switch destinations. For one combined terminal you can also run `uv run python -m dashboard all` after setting the environment once.

1. Open [Festival Shop](http://127.0.0.1:8000/) and wait for stock to load. Ready means the recorder is idle. The default warm-up takes about 30 seconds.
2. Select Missing ETA in [Delivery](http://127.0.0.1:9100/). Wait for the null preview. The preview only contacts delivery.
3. Check out with one available blanket and no coupon. Expect HTTP 500. Restore Normal. A 401 needs a shop page reload. A 409 can mean stock ran out before delivery was called.
4. Allow 15 seconds for post-incident capture, then wait for upload confirmation and inbox polling. Open the new incident in [Speedthinking](http://127.0.0.1:8100/) and click Replay incident. Look for Matched in Finch. A repeat during capture joins the open incident. The same failure can be suppressed for 60 seconds after the archive is saved.

Follow the request ID from `request` to `triggered` and `archive_saved`. Follow the incident ID from there to `upload_confirmed` and `inbox_latest`. If publication fails, preserve the outbox. The shop, delivery service and dashboard write separate rotating logs under `.st_dashboard`. A background reset sends diagnostic events to those files.

```powershell
Get-Content .st_dashboard/shop.log -Tail 25 -Wait
```

## 5. Live acceptance checklist

1. Verify S3 public access blocking, encryption and lifecycle configuration. Confirm a request without x-api-key receives 401 and `uv run st list` succeeds. No credentials belong in browser code.
2. Follow the [six-request inventory sequence](task8.md#record-with-postman). Allow the full post-window to complete. Wait for a confirmed upload and one notification. Inspect the same ID under incidents/ in S3. Only published/ markers make an incident discoverable.
3. Run `uv run st pull ST-xxxxxxxx` with the real ID. Compare `Get-FileHash .\incidents\ST-xxxxxxxx.tar.gz` with the dashboard's SHA-256. Pull refuses to overwrite. A local copy under incidents/ is never an AWS read fallback.
4. Stop the example with `uv run st demo --stop`. Restart the dashboard with a different empty ST_SPOOL_DIR. Open the same incident from AWS. In a separate terminal without a key, verify retrieval fails visibly. Reload the correct environment.
5. Replay all six requests. Expect Matched, 33 calls, no unused calls, no socket or SQLite attempts. Verify A and B against the identical archive digest. Both should return 409. A should diverge on cache invalidation and B should resolve. Confirm the execution evidence says Amazon S3 and Finch.
6. Record the real results, including failures. Neither local mocks nor a successful deployment prove the full round trip.

## 6. Fallback, measurement and cleanup

The example spools newly assembled archives in `ST_SPOOL_DIR/.aws-outbox/<endpoint-hash>/`. The worker removes a file only after the service acknowledges its ID, size and SHA-256. A transient failure gets up to three retries. Unconfirmed files stay under quota. Restart the example on the same endpoint to retry retained files. Inspect a fallback with `uv run st list --store <outbox-directory>`. A missing or changed URL creates a different outbox. Check the previous location explicitly. Do not delete files pending recovery. A full or unwritable outbox can lose new incidents.

Read [the benchmark notes](../bench/README.md) before running any upload tests. For the video use the [three-minute storyboard](task9-plan.md#96--recorded-submission). Hide tokens, account information, signed URLs and clipboard operations. Label time cuts.

To return to local mode stop both launchers and run the following in each terminal before starting them again.

```powershell
.\scripts\aws.ps1 -Local
Remove-Item Env:ST_SPOOL_DIR -ErrorAction SilentlyContinue
```

For teardown, first preserve the recordings you want and check the account and region again. Review the named stack and its outputs before deleting anything. The data bucket is deliberately retained on stack deletion or replacement. Its staging and committed lifecycle rules use one day and 30 days respectively. Expiration is asynchronous. Remove only confirmed project objects and the retained bucket manually when ready. Review remaining SAM artifact storage and logs separately. Never empty a shared SAM bucket. No automatic teardown is performed.
