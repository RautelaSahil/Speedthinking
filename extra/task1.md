# Task 1 Log — Project Bootstrap & M0 Vertical Slice (Incident 2)

**Date:** 2026-12-18  
**Milestone:** M0 (Vertical slice on Incident 2: HTTP boundary record + replay)

---

## 1. What Was Built

### Root Layout (Isolated `core` + `demo` + `extra`)
```text
Speedthinking/
  .gitignore
  core/                       # Isolated uv project for the Speedthinking SDK
    .python-version           # 3.10
    pyproject.toml            # speedthinking package (no FastAPI/Uvicorn deps)
    speedthinking/
      __init__.py             # Exports STMiddleware, configure, deps
      context.py              # contextvars: req_id, staging list, per-kind ord, in_recorder guard
      events.py               # Event, RequestRecord, FailureInfo, canonical_json, compute_fp, compute_signature
      redact.py               # Pre-buffer redaction (header allowlist, drop fields, pseudo_email/id, idempotent mask_shape/digits, strip_url)
      runtime.py              # ST_MODE (off/record/replay), configure(), deps.http proxy
      adapters/
        __init__.py
        http.py               # RecordingTransport & ReplayTransport (httpx.AsyncBaseTransport)
      middleware.py           # Pure-ASGI STMiddleware (captures request, response, exception; re-raises app exceptions)
      replay.py               # Replayer, ReplayCursor (strict ordered repro cursor), socket_guard, ReplayReport
    tests/
      test_m0_core.py         # Pure-ASGI core tests (no FastAPI dependency)
  demo/                       # Isolated uv project simulating production deployment
    .python-version           # 3.10
    pyproject.toml            # Depends on fastapi, uvicorn, httpx, and speedthinking from ../core
    delivery_mock/
      __init__.py
      main.py                 # FastAPI mock service: POST /_fault (ok/null_eta/slow) & POST /quote
    demo_app/
      __init__.py
      main.py                 # FastAPI festival-shop wrapped in STMiddleware; POST /orders/checkout triggers TypeError on null eta_days
    tests/
      test_m0_vertical_slice.py  # End-to-end record -> replay test for Incident 2
  extra/
    task1.md                  # This log
```

---

## 2. Environment & Tooling Decisions

1. **Tooling (`uv`):** Installed `uv` `0.13.17` via `winget` (`astral-sh.uv`) so neither `core` nor `demo` installs packages into the global Python environment.
2. **Python Version Baseline:**
   - The spec originally targeted Python 3.12; we switched the baseline to **`>=3.10`** (`.python-version` set to `3.10`).
   - On this machine, `uv` resolved the local interpreter `CPython 3.10.11` (`C:\Users\SAHIL\AppData\Local\Programs\Python\Python310\python.exe`), which is compatible with a `3.10.12` target.
   - Python 3.10 compatibility adjustments applied:
     - Used `datetime.timezone.utc` instead of `datetime.UTC` (3.11+).
     - Used `Literal[...]` instead of `enum.StrEnum` (3.11+).
     - Avoided `typing.Self`, `asyncio.TaskGroup`, and `tomllib`.
3. **Two Isolated Environments:**
   - `core/.venv` contains only the SDK (`httpx`, `pydantic`, `orjson`, plus `pytest`/`pytest-asyncio` for dev). It has zero web-framework dependencies.
   - `demo/.venv` contains `fastapi`, `uvicorn`, `httpx`, and installs `speedthinking` from `../core`.
4. **Editable Link (Cleanup Note):**
   - In `demo/pyproject.toml`, `speedthinking` is currently configured as:
     ```toml
     [tool.uv.sources]
     speedthinking = { path = "../core", editable = true }
     ```
   - **TODO for final cleanup:** We may change `editable = true` to non-editable (`editable = false` / wheel install) during final cleanup to simulate a real packaged deployment even more strictly.

---

## 3. Design Details Implemented in M0

- **Strict Per-Request Cursor (`ReplayCursor`):** Repro mode compares `(kind, op, fp)` sequentially against recorded boundary events (`http_out` in M0) and checks `unconsumed_events == 0` at the end of the request.
- **Idempotent Masking for `fp` Consistency:** `mask_shape` and `mask_digits` are deterministic and idempotent (`mask_shape` maps `a-z -> x`, `A-Z -> X`, `0-9 -> 0`, keeping non-alnum ASCII), so redacted inbound values forwarded by app code produce the exact same fingerprint during replay as during recording.
- **`DivergenceError` Isolation:** `DivergenceError` inherits from `BaseException` so app-level `except Exception` blocks cannot swallow a replay divergence and turn it into a false `Matched` or `Resolved`.
- **Socket Guard:** `socket_guard()` patches `socket.socket.connect` and `socket.socket.connect_ex` during replay to detect and block stray network calls (`connect_attempts == 0`). Note: per spec, this is detection only, not a security boundary (Finch `--network none` is M7).
- **Signature Stability:** `compute_signature(exc)` uses `sha1(exc_type:file_basename:func)[:12]`, excluding line numbers and skipping SDK/site-packages frames so the signature identifies the app frame (`main.py:checkout`).

---

## 4. Verification & Observed Results

### Run Commands
From `core/`:
```powershell
uv sync
uv run pytest -v
```
Result: **2 passed in 0.28s**
- `tests/test_m0_core.py::test_m0_pure_asgi_record_and_replay_matched` — `PASSED`
- `tests/test_m0_core.py::test_m0_replay_detects_divergence_on_mutated_handler` — `PASSED`

From `demo/`:
```powershell
uv sync
uv run pytest -v
```
Result: **1 passed in 0.63s**
- `tests/test_m0_vertical_slice.py::test_incident2_record_and_replay_matched` — `PASSED`
  - Confirmed `delivery_mock` `null_eta` (`{"eta_days": None, "fee": 49}`) caused `TypeError` in `demo_app`.
  - Confirmed `delivery_mock` reset back to `ok` did not affect replay.
  - Confirmed `Replayer(demo_asgi_app).replay(...)` re-encountered `TypeError` in `demo_app`, returning `verdict == "Matched"`, `consumed_events == 1`, `unconsumed_events == 0`, `connect_attempts == 0`.

---

## 5. Next Steps (Task 2 / M0b)
- Add remaining adapters (`clock`, `rand`, `auth`, `db`, `cache`) to `core/speedthinking/adapters/`.
- Expand `demo_app` endpoints (`/products/{sku}`, `/admin/inventory/adjust`, `/admin/cache/refresh`, full `/orders/checkout`) and SQLite seeding.
