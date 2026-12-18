# Task 3 log — M1 in-memory privacy

**Status** — Implemented and tested locally. See [the plan](task3-plan.md) for the test strategy.

## Recording behavior

- RequestSession accumulates rule counts and unique essential field paths. RequestRecord carries both into MemorySink. Metadata consumes the staging budget, and an individual record larger than the sink is rejected. An exhausted budget can omit diagnostics while still setting `incomplete`.
- The festival-shop defaults in `core/speedthinking/config.py` register public routes, SKUs, coupons and identity uses. Unknown paths and unapproved stock keys lose replay fidelity. The inventory adjustment preserves an integer delta on its route. The integration test uses -4 after one unit has sold. A core test checks -5.
- Registered SQL uses positional parameter rules and explicit result columns by table. Unknown statements keep the fixed `<unregistered>` marker and exclude the text, parameters and rows. Invalid or expired authentication results omit claims. Exception messages stay null across adapter, reported and unhandled failures.
- Recording always pseudonymizes raw identifiers, even strings matching a pseudonym pattern. Integer and text forms of the same user ID share a mapping. Emails use lowercase normalization. Replay hashes the handler's actual outbound HTTP arguments without applying a second HMAC. The process key stays in memory.
- A successful quote with an explicit null ETA is replayable. An absent ETA makes the capture incomplete. Timeouts do not require a response field.

## Configuring the demo policy

Use `STConfig` with `configure(config=...)`. Extend the default tuples when adding routes. Replacing a tuple replaces its defaults.

- `public_paths`, `public_skus` and `public_coupons` are exact allowlists. Product paths and stock cache keys use the SKU list. The registered outbound path is `/quote`.
- `essential_fields` accepts tuples of method, route, JSON scope, top-level key and nullable flag. For example, `("POST", "/orders/checkout", "request.body", "qty", False)` requires quantity. Required fields still obey privacy rules.
- `identity_uses` accepts method, route, boundary field and use. Only `equality` and `irrelevant` allow pseudonymization without a loss flag. Declare equality only if the normalization preserves the application's comparisons. For example, email-domain checks require a different policy and currently produce Incomplete when declared.

## Verification

Ran `.venv\Scripts\python.exe -m pytest -q --tb=short` from each project root using its existing environment.

| Suite | Baseline | After M1 |
|---|---:|---:|
| core | 14 passed | 27 passed |
| demo | 2 passed | 2 passed |

The demo emitted one FastAPI OpenTelemetry deprecation warning at baseline and after M1.

- Zero tested canary hits at staging, serialized sink and failure output, and captured SDK logs. Tests check positive event sequences as well as leak absence.
- A fresh interpreter using a different HMAC key returned Matched for the original HTTP call and Diverged for a changed identity. Both runs observed zero connection attempts.
- The existing HTTP-only Incident 2 regression passed. Demo tests checked inventory SQL parameter agreement, auth-to-order identity consistency, rollback and recovery. Full multi-request replay remains M4.
- Fault injection, off mode, concurrent and nested session isolation, metadata overflow, URL stripping, unknown SQL, claim suppression, and null versus missing values passed.

## Limits and next step

The tests cover synthetic fixtures. Policies rely on the registered schema, including public field names, hostnames, numeric business fields and application-defined identifiers. Do not use secrets in these positions. Shape masks collide and replace non-ASCII characters with question marks. Numeric masks are lossy. The SDK cannot infer application branches, or guarantee equivalent behavior for transformed values. The middleware temporarily collects capped raw chunks to decode bodies before creating sanitized events.

M2 should reuse these fixtures against the ring and decompressed packages, aggregate counts and essential paths, and mark relevant incomplete captures unfaithful. No package, cloud or sandbox work was included here.
