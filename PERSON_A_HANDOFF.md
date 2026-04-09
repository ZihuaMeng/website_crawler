# Person A Handoff Contract

## Scope

Person A owns the crawler core:

- URL normalization and extraction guardrails
- robots fetch and robots allow/deny decisions
- request execution order
- redirects
- crawl-delay handling
- broken-page diagnostics

This document describes the current crawler-core baseline and the additive downstream
snapshot surfaces that Person B and other downstream owners should consume.

## Core Guarantees

- The crawler only attempts normalized `http` and `https` URLs.
- Page fetch flow remains `robots -> HEAD -> GET`.
- Redirect handling is based on the `HEAD` response and returns normalized redirect targets into the frontier.
- Robots decisions follow the current HW8 baseline semantics:
  - crawler-specific section preferred over wildcard
  - current first-match rule behavior preserved
- Duplicate content is recorded through `pt-content`.
- Anchor text is staged through `pt-pending-anchors` and merged into crawl rows when the target is visited.
- Request failures during robots fetch, `HEAD`, or `GET` are recorded durably in `pt-fetch-errors`.
- Exact frontier dedup is applied at the normalized-URL batch boundary before the next frontier iteration.
- Coarse per-iteration metrics are recorded in `pt-crawl-metrics`.

## Tables And Fields

### `pt-crawl`

Key:
- `Hasher.hash(normalizedUrl)`

Stable fields:
- `url`
- `attempted`
- `responseCode`
- `contentType`
- `length`
- `page`
- `canonicalURL`

Additional fields:
- `anchor:<sourceHash>` columns may appear as anchor text accumulates.
- `contentHash`
- `fetchedAt`
- `redirectTargetURL`

### `pt-content`

Key:
- SHA-1 of page bytes

Stable field:
- `canonicalURL`

### `pt-pending-anchors`

Purpose:
- internal staging table for anchor text before a target URL is crawled

Status:
- useful operationally, but not intended as a cross-team contract surface

### `pt-hosts`

Key:
- `protocol://host:port`

Operational fields written today:
- `robotsFetched`
- `robotsBody`
- `crawlDelaySeconds`
- `lastRobotsFetchTime`
- `lastRequestTime`
- `lastRequestUrl`
- `nextAllowedAt`
- `robotsUrl`
- `robotsStatusCode`
- `robotsContentType`
- `robotsContentLength`
- `robotsFetchError`
- `robotsFetchErrorTime`
- `robotsFetchErrorClass`
- `robotsFetchErrorMessage`
- `lastFetchErrorTime`
- `lastFetchErrorStage`
- `lastFetchErrorMethod`
- `lastFetchErrorUrl`
- `lastFetchErrorClass`
- `lastFetchErrorMessage`

Contract note:
- `robotsFetched`, `robotsBody`, `crawlDelaySeconds`, `lastRequestTime`, and `lastRequestUrl` reflect active crawler-core state.
- `nextAllowedAt` is advisory only and must not be treated as a distributed lock or a global scheduling guarantee.
- the `robots*Error*` and `lastFetchError*` fields are observability metadata, not ranking or frontier inputs.

### `pt-fetch-errors`

Purpose:
- durable request-failure log for crawler-core debugging

Typical fields:
- `timestamp`
- `stage`
- `method`
- `rawUrl`
- `contextUrl`
- `requestUrl`
- `hostKey`
- `exceptionClass`
- `message`

Contract note:
- this is an operational diagnostics table
- empty on clean runs is expected

### `pt-crawl-metrics`

Purpose:
- coarse per-iteration crawler metrics for profiling duplicate growth and checkpoint cost

Typical fields:
- `iteration`
- `timestamp`
- `frontierBeforeDedup`
- `frontierAfterDedup`
- `dedupDropped`
- `crawled`
- `checkpointSaveMillis`

Contract note:
- operational only
- not a downstream indexing contract surface

## Snapshot Export Surfaces

Downstream consumers should prefer the additive `Crawl Snapshot v1` surfaces documented in
[CRAWL_SNAPSHOT_V1.md](CRAWL_SNAPSHOT_V1.md):

- `pt-snapshot-manifests-v1`
- `pt-snapshot-docs-v1-<snapshotId>`
- `pt-snapshot-url-aliases-v1-<snapshotId>`
- `pt-snapshot-anchor-edges-v1-<snapshotId>`

## Advisory Vs Stable

Treat as contract-stable for downstream integration:
- completed snapshot manifests in `pt-snapshot-manifests-v1`
- the snapshot table shapes documented in `Crawl Snapshot v1`
- normalized URL form already emitted by the crawler
- current redirect and robots decision semantics

Treat as advisory or internal:
- `pt-crawl`
- `pt-content`
- `pt-hosts.nextAllowedAt`
- `pt-hosts.lastRequestTime`
- `pt-hosts.lastRequestUrl`
- `pt-hosts.robotsContentType`
- `pt-hosts.robotsContentLength`
- `pt-hosts.lastFetchError*`
- `pt-hosts.robotsFetchError*`
- `pt-pending-anchors`
- `pt-fetch-errors`
- `pt-crawl-metrics`
- dynamic `anchor:<sourceHash>` columns

## Deferred Extensions

These were intentionally left for later phases:

- `GET` fallback when `HEAD` is broken
- standards-heavier robots matching
- true distributed host-aware scheduling
- broader URL parser hardening
- HTML parser replacement
- large-response limits and retry policy redesign

## Recommended Person B Assumptions

- Consume only snapshot manifests plus manifest-referenced snapshot tables.
- Treat `pt-hosts` as operational metadata, not as a frontier scheduler source of truth.
- Do not assume `pt-fetch-errors` exists for every dropped URL; it only records failures at observable request stages.
- If future scheduling logic needs stronger host coordination, add it as a later-phase extension instead of reinterpreting `nextAllowedAt` as a guarantee.
- If a manifest count is `0`, the corresponding snapshot table may not materialize physically in KVS; treat the manifest counts as authoritative in that case.
