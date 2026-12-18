# Task 3 plan — M1 redaction and in-memory privacy

**Status** — Proposed. Implementation and test runs are pending.

**Exit criterion** — The tested secrets never reach staged events, sink output or SDK logs. Whenever capture loses a property the demo needs for replay, the recorder marks the request incomplete. Application behavior stays unchanged.

Keep the existing Python 3.10-compatible core and demo projects. Reuse RequestSession, RequestRecord, MemorySink and the current Incomplete verdict. M2 owns the ring, packages and capture report. M3 and M4 own additional replay adapters and multi-request replay.

## 1. Define what each operation needs

Declare policies by route or registered operation, boundary and field path. Each policy specifies allowed types, when the field is required, whether null is valid, the transformation and the property replay needs. The SDK cannot infer which branches arbitrary application code takes.

| Scope and field | Required behavior | Regression check |
|---|---|---|
| POST /admin/inventory/adjust · `request.body.delta` | Keep the exact integer only on this route. Reject booleans as integers for capture. | The current mask changes -5 to -9. The recorded request and SQL parameter must both contain -5. |
| Product stock lookup · `db.query.products.stock` | Keep the exact stock in each returned row. | Zero stock survives. An empty result is valid. A row missing stock is incomplete. |
| Successful delivery quote · `http_out.quote.response.eta_days` | Preserve a number or explicit null, including key presence. | Null must still trigger Incident 2. A missing key is incomplete. A timeout has no response body to check. |
| Successful identity verification · `auth.verify.claims.sub` | Pseudonymize when the declared use needs only stable identity equality across JSON, auth and DB. | The same entity joins correctly. An invalid token requires no subject. |
| Coupon lookup · `db.query.coupons.expires_at` | Preserve the timestamp for returned coupons. | Both clock comparisons use the recorded expiry. |

Evaluate requirements only for applicable operations and outcomes. A preserved field or a transformation known to preserve its declared use passes. An unexpectedly missing, dropped, invalid or irreversibly masked essential field makes the event and request incomplete. Record the configured path once in `essential_redaction`. Distinguish missing keys from null by testing membership before reading values.

For pseudonymized fields, require an explicit declaration of compatible use or that the field is irrelevant to replay. Otherwise mark the request incomplete. Equality can survive consistent identity mapping. Domain checks, numeric ranges, prefixes and sorting require separate guarantees. Never keep sensitive data just to obtain a complete capture.

## 2. Write the tests before changing the recorder

Run `uv run pytest -q` separately in `core/` and `demo/` to establish the baseline. Task 2 reported 14 core and 2 demo tests. Add `core/tests/test_privacy.py` using pure ASGI, SQLite and a mock HTTP transport. Extend `demo/tests/test_m0b_endpoints.py` for route-specific behavior.

For each fixture, declare the expected request count and ordered event kinds and operations, including any deliberate omissions. Inspect snapshots at entry to `RequestSession.try_stage`, complete MemorySink records, primary and associated failures, and captured SDK logs. Assert the sanitized values and flags as well as scanning for synthetic secrets. A recorder that emits nothing must fail the positive checks.

| Test group | Inputs and assertions |
|---|---|
| Direct and encoded leaks | Use CANARY_EMAIL, CANARY_TOKEN, CANARY_PASSWORD, CANARY_CARD and a distinctive numeric ID. Check raw, numeric and URL-encoded forms in headers, nested arrays and dictionaries, mixed-case keys, login bodies, DB rows and parameters, cache keys and values, and HTTP requests and responses. |
| Unexpected shapes | Put an object under an allowed scalar, a secret in a dynamic URL segment and an unsupported object with failing string conversions in a cache value. Verify omission and incomplete flags without invoking conversion methods. |
| Identity and provenance | Exercise integer 42 and string "42" in the same identity domain, distinct IDs, a genuine input resembling a pseudonym, an invalid JWT carrying claims, and a domain-dependent email rule. Verify no key material appears in any output. |
| Failures | Embed secrets in reported, unhandled and dependency exceptions. Force sanitizer errors before and after a dependency call. Check the original inputs, result or exception, exactly one real call, no raw fallback and an incomplete capture. |
| Accounting | Test concurrent and nested requests, repeated fields, metadata budget exhaustion and off mode. Check exact counts, path isolation and zero off-mode sanitization. |

## 3. Implement capture and accounting

1. **Request metadata** — In `config.py`, `context.py`, `events.py` and `middleware.py`, resolve configured policies and collect request-local `redactions` and `essential_redaction`. Count each transformation once when applied. Serialization, fingerprinting and replay must leave counts unchanged. Restrict labels to configured names, account for metadata in staging and sink bytes, and flag overflow without exceeding limits.
2. **Boundary rules** — In `redact.py` and the adapters, validate scalar types and allowed values before keeping them. Apply case-insensitive sensitive-key rules recursively. Drop unsupported types and flag incomplete without arbitrary `str()` or `repr()`. Preserve login body exclusion. Validate allowed header values, public SKU and cache key suffixes. Strip URL credentials, query and fragment. Preserve registered safe paths and sanitize dynamic segments on inbound and outbound paths. Flag lost replay inputs.
3. **Database and auth** — Map registered statements to positional rules, table and allowed result columns using `DB_COLUMNS`. Unknown SQL emits only safe operation metadata and marks capture incomplete. Omit statement text, parameters and rows. Keep auth outcomes without tokens. Only retain allowed, validated claims from verified identities. Suppress claims for invalid or expired results.
4. **Exceptions** — Keep all recorded messages null for M1, including explicitly reported failures and adapter errors. Retain type, application frames and signature where available. Defer `SafeMessage`. Any future opt-in requires registered static templates, allowlisted typed parameters, a 200-character cap and full omission on sanitization failure.

## 4. Separate recording from replay

- **Production input** — Remove format-based trust from the redaction helpers. A raw string resembling `id_<hex>` still receives the configured transformation. Normalize integer and string IDs together only where the schema declares them equivalent. Use one in-memory HMAC key per process. Never emit it in records, logs, exceptions or future packages.
- **Replay input** — Split the shared HTTP argument builder in `adapters/http.py` into common canonicalization and distinct capture and replay paths. Only the internal replay path may reuse recorded sanitized values. Compare the actual handler call against the expected fingerprint. Never copy expected arguments into the actual call or infer trust from a string pattern. Unsupported transformations must fail visibly.
- **Proof** — Record with key A, then replay the sanitized fixture in a fresh process with key B. Assert unchanged fingerprints, no second HMAC and no access to key A. Change one handler argument and require Diverged. Retain the existing limited shape and digit masks for M1, test repeat application and document collisions and Unicode loss. Treat unsupported essential semantics as incomplete.

## 5. Completion checks

- Rerun both suites. Record measured results and limitations in `extra/task3.md` after implementation.
- Require zero tested canary hits at every inspection point, correct positive event assertions and unchanged application behavior. This establishes coverage for the tested cases only.
- Verify the HTTP-only Incident 2 regression returns Matched with no unconsumed events or connection attempts. A missing essential ETA key must yield Incomplete. Check the inventory adjustment against its recorded SQL parameter without claiming full Incident 3 replay.
- In M2, reuse the fixtures against ring dumps and decompressed packages. Verify bounded metadata aggregation and `faithful=false` for relevant incomplete captures.
