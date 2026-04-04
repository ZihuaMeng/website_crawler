# Person A Handoff Contract

## Scope

Person A owns the crawler core:

- URL normalization and extraction guardrails
- robots fetch and robots allow/deny decisions
- request execution order
- redirects
- crawl-delay handling
- broken-page diagnostics

This document describes the current Phase 1 baseline that downstream work should integrate against.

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

## Advisory Vs Stable

Treat as contract-stable for downstream integration:
- `pt-crawl` row shape and keying
- `pt-content.canonicalURL`
- normalized URL form already emitted by the crawler
- current redirect and robots decision semantics

Treat as advisory or internal:
- `pt-hosts.nextAllowedAt`
- `pt-hosts.lastRequestTime`
- `pt-hosts.lastRequestUrl`
- `pt-hosts.robotsContentType`
- `pt-hosts.robotsContentLength`
- `pt-hosts.lastFetchError*`
- `pt-hosts.robotsFetchError*`
- `pt-pending-anchors`
- `pt-fetch-errors`

## Deferred Extensions

These were intentionally left for later phases:

- `GET` fallback when `HEAD` is broken
- standards-heavier robots matching
- true distributed host-aware scheduling
- broader URL parser hardening
- HTML parser replacement
- large-response limits and retry policy redesign

## Recommended Person B Assumptions

- Consume `pt-crawl` as the crawler-core output contract.
- Treat `pt-hosts` as operational metadata, not as a frontier scheduler source of truth.
- Do not assume `pt-fetch-errors` exists for every dropped URL; it only records failures at observable request stages.
- If future scheduling logic needs stronger host coordination, add it as a later-phase extension instead of reinterpreting `nextAllowedAt` as a guarantee.
