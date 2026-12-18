# Task 2 Log — Full Boundary Adapters, Middleware Lifecycle & Demo App (M0b)

**Date:** 2026-12-18  
**Milestone:** M0b (`clock`, `rand`, `auth`, `db`, `cache`, `http` real + recording adapters, full `STMiddleware`, full `festival-shop` demo endpoints)

---

## 1. What Was Built

### Core SDK Additions & Updates (`core/speedthinking/`)
- **`config.py`**: `STConfig` with env overrides (`ST_MODE`, `ST_MAX_BODY_BYTES`, `ST_MAX_EVENT_BYTES`, `ST_STAGING_BYTES`, `ST_MAX_INFLIGHT_RECORDED`, `ST_MEMORY_SINK_RECORDS`, `ST_MEMORY_SINK_BYTES`, `ST_EXCLUDED_BODY_PATHS`).
- **`context.py`**: `RequestSession` lifecycle (`ADMIT -> ACTIVE -> FINALIZE -> CLOSE`), monotonic per-request `seq` & per-kind `ord` allocation (no post-hoc renumbering), staging byte budget enforcement (`try_stage`), failure precedence (`resolve_failures`), nested session token restoration, and `recorder_guard`.
- **`recorder.py`**: Shared `record_sync` & `record_async` mechanism used by all recording adapters:
  - Enforces mode contract (`off`: real dependency with zero sanitization/fingerprinting; `record`: capture pre-execution arg snapshot -> measure timing -> execute real dependency once -> capture result/exception snapshot -> stage; `replay`: fail closed with `ReplayIsolationError`).
  - Enforces `max_event_bytes` via structured truncation (`{"_truncated": True, "orig_bytes": N}`, `incomplete=True`)—never slicing serialized JSON.
  - Short-circuits immediately when `session.budget_exhausted` is set.
- **`sinks.py`**: `RecordSink` protocol and lightweight, non-blocking `MemorySink` bounded by both `max_records` and `max_bytes`.
- **`redact.py`**: Deep-copied snapshots, boundary-specific allowlists (`HTTP_IN_KEEP_FIELDS`, `HTTP_OUT_REQ_KEEP_FIELDS`, `HTTP_OUT_RESP_KEEP_FIELDS`, `HTTP_RESP_KEEP_FIELDS`), `SQL_ALLOWLIST` (unregistered SQL and params excluded + marked `incomplete=True`), `CACHE_KEEP_PREFIXES` (`stock:`), and no arbitrary exception messages.
- **`adapters/`**:
  - `clock.py`: `RealClock`, `RecordingClock`.
  - `rand.py`: `RealRand`, `RecordingRand`.
  - `auth.py`: `JwtAuth` (PyJWT HS256), `RecordingAuth` (never stores raw tokens or secrets; pseudonymizes `claims.sub`).
  - `db.py`: `SqliteDb` (request-scoped connection slot with WAL mode, `busy_timeout=5000`, `check_same_thread=False`, explicit `BEGIN`/`COMMIT`/`ROLLBACK` transaction ownership, automatic rollback/close on exit) and `RecordingDb`.
  - `cache.py`: Thread-safe bounded `TTLCache` (deep-copy isolation on `set`/`get`) and `RecordingCache`.
  - `http.py`: Updated `RecordingTransport` to use `record_async` and mark unsupported binary bodies `incomplete=True`.
- **`runtime.py`**: Explicit runtime ownership of shared `httpx.AsyncClient` (`startup()` / `await aclose()`), fail-closed `_FailClosedReplayAdapter` for unimplemented replay adapters (`ReplayAdapterUnavailableError`), and `deps.{http,clock,rand,auth,db,cache}` resolution.
- **`middleware.py`**: Full `STMiddleware` + `report_exception(exc)`:
  - Effective body cap reconciled with `max_event_bytes` (`min(max_body_bytes, max(512, max_event_bytes - 1024))`).
  - Excludes `/login` request/response bodies; clears raw body buffers immediately after processing.
  - Transparent ASGI request & response streaming; handles `text/plain` responses (e.g. Starlette 500 text) via `mask_shape` instead of falsely flagging `body_unsupported`.
  - Separate `asyncio.CancelledError` handling (records cancel event, cleans up resources, re-raises).
  - Failure precedence: `1)` terminal unhandled exception, `2)` `report_exception()`, `3)` `HTTP5xx` (retaining secondary failures in `associated_failures`).

### Demo App (`demo/demo_app/`)
- **`seed.py`**: Initializes SQLite schema (`users`, `products`, `coupons`, `orders`) with WAL mode and seeds `WINTER-BLANKET` (`stock=5, price=100.0`), coupon `WINTER25`, customer, and admin users.
- **`checkout.py`**: Business logic exercising `deps.auth`, `deps.clock`, `deps.db`, `deps.cache`, `deps.http`, and `deps.rand` (including Incident 1 `DiscountExpiredError`, Incident 2 `TypeError`, and Incident 3 `InventoryStateError` triggers).
- **`main.py`**: FastAPI `festival-shop` with lifespan (`startup()` / `await aclose()`), `STMiddleware`, and all 5 endpoints: `POST /login`, `GET /products/{sku}`, `POST /orders/checkout`, `POST /admin/inventory/adjust`, and `POST /admin/cache/refresh`.

---

## 2. Verification & Observed Results

### `core/` (`uv run pytest -v`)
**14 passed in 2.00s** ([test_m0_core.py](file:///c:/Users/SAHIL/Desktop/Project/Speedthinking/core/tests/test_m0_core.py), [test_m0b_core.py](file:///c:/Users/SAHIL/Desktop/Project/Speedthinking/core/tests/test_m0b_core.py)):
- M0 pure-ASGI HTTP record/replay (`Matched`) and mutated handler divergence (`Diverged`).
- Mutable argument & result snapshots preserved across caller/dep mutations.
- Failure precedence (terminal crash > `report_exception` > `HTTP5xx`) and non-duplication.
- Missing replay adapter fails closed (`ReplayAdapterUnavailableError` / `ReplayIsolationError` -> `Diverged`).
- Oversized structured events marked `incomplete=True` with valid JSON; `MemorySink` enforces count & byte caps.
- Nested request contexts restored cleanly.
- Repeated `configure` / `startup` / `aclose` cycles close all HTTP clients with zero leaks.
- Unsupported binary request body preserved unchanged for app while event marked `incomplete=True`.
- `ST_MODE=off` executes real deps with zero sanitization or fingerprinting calls.
- Exhausted staging budget skips capture work while running real dependencies.
- SQLite request-scoped transactions: commits, exception rollbacks, recorder failures during transactions, connection cleanup, and concurrent threadpool isolation.
- Streaming ASGI responses and `CancelledError` propagation.
- Privacy controls (`/login` body exclusion, unregistered SQL exclusion, no raw tokens) and `ReplayCursor` compatibility across mixed boundary kinds.

### `demo/` (`uv run pytest -v`)
**2 passed in 2.03s** ([test_m0_vertical_slice.py](file:///c:/Users/SAHIL/Desktop/Project/Speedthinking/demo/tests/test_m0_vertical_slice.py), [test_m0b_endpoints.py](file:///c:/Users/SAHIL/Desktop/Project/Speedthinking/demo/tests/test_m0b_endpoints.py)):
- M0 Incident 2 regression test (`Matched` with `0` divergences, `0` unconsumed events, `0` connect attempts).
- Full 5-endpoint `festival-shop` integration test under `ST_MODE=record`: verifies `/login` excludes password & token, `/products/{sku}` cache miss -> hit, `/orders/checkout` captures all 6 boundary kinds, `/admin/inventory/adjust` triggers `InventoryStateError` + DB rollback, and `/admin/cache/refresh` recovers cache to `0` (`409` on subsequent checkout).

---

## 3. Next Steps (Task 3 / M1)
- Expand `core/speedthinking/redact.py` to full redaction policy (`DB_COLUMNS` per-table rules, `essential_redaction` tracking, `SafeMessage` exception sanitization, redaction counters for `capture-report.json`).
- Add `tests/test_privacy.py` canary suite (`CANARY_EMAIL`, `CANARY_TOKEN`, `CANARY_PASSWORD`, `CANARY_CARD`).
