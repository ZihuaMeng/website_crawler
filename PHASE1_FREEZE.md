# Phase 1 Freeze

## What Changed

- Added durable fetch diagnostics:
  - `pt-fetch-errors` records stage-aware request failures.
  - `pt-hosts` now records robots fetch metadata and last fetch error metadata.
- Reduced crawl-delay hot-loop churn:
  - delayed URLs pause briefly before requeueing instead of bouncing immediately.
  - `pt-hosts.nextAllowedAt` is now written for observability.
- Hardened narrow URL normalization:
  - scheme-relative URLs such as `//host/path` now inherit the base protocol correctly.
  - malformed explicit ports are rejected during normalization instead of falling through later exception paths.

## Intentionally Unchanged

- `HEAD`-first crawl behavior
- current robots decision semantics, including the existing first-match behavior
- overall Flame frontier loop shape
- `URLParser` design
- HTML extraction strategy
- distributed host scheduling guarantees
- `GET` fallback for broken `HEAD` responses

## Current Validation

- compile and jar build checks
- HW8 `simple.crawltest.cis5550.net` smoke run
- HW8 `advanced.crawltest.cis5550.net` smoke run
- local Phase 1 regression harness
  - `HEAD`-first behavior
  - robots decision freeze
  - redirects
  - crawl-delay timing and `nextAllowedAt`
  - durable fetch diagnostics
  - normalization edge cases

Run the local harness from the `crawler_core/` directory with:

```sh
sh ./run_phase1_regression.sh
```

## Caveats

- `nextAllowedAt` is advisory metadata only. It is not a distributed host scheduling guarantee.
- `pt-fetch-errors` is expected to stay empty on clean runs and only populate on real request failures.
- `pt-hosts` should be inspected via direct host-key lookup when you need exact rows.
- URL handling is still intentionally lightweight outside the Phase 1 fixes. IPv6 literals, userinfo, and broader RFC edge cases were deferred.
- Robots behavior is frozen to the current HW8 baseline, not upgraded to standards-heavier matching yet.
