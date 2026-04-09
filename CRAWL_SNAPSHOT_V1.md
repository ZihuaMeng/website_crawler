# Crawl Snapshot v1

`Crawl Snapshot v1` is the stable downstream handoff contract owned by Person A.

The crawler's internal tables remain useful operationally, but downstream indexing
owners should consume only the completed snapshot manifest plus the manifest-referenced
snapshot tables.

## Consumption Rule

- Treat `pt-snapshot-manifests-v1` as the source of truth.
- A snapshot is consumable only when its manifest row exists and `status=complete`.
- Ignore snapshot temp tables and any snapshot-shaped tables that do not have a
  corresponding manifest row.

## Publication Model

For each snapshot export:

1. The exporter creates a unique `snapshotId`.
2. It writes to temporary tables:
   - `pt-snapshot-docs-v1-<snapshotId>-tmp`
   - `pt-snapshot-url-aliases-v1-<snapshotId>-tmp`
   - `pt-snapshot-anchor-edges-v1-<snapshotId>-tmp`
3. After all rows are written and counted, it renames those tables to:
   - `pt-snapshot-docs-v1-<snapshotId>`
   - `pt-snapshot-url-aliases-v1-<snapshotId>`
   - `pt-snapshot-anchor-edges-v1-<snapshotId>`
4. Only after that does it write the manifest row in `pt-snapshot-manifests-v1`.

If export fails before the manifest row is written, the snapshot is not consumable.

## Snapshot Surfaces

### `pt-snapshot-manifests-v1`

Key:
- `snapshotId`

Stable fields:
- `schemaVersion`
- `status`
- `exportedAt`
- `docsTable`
- `urlAliasesTable`
- `anchorEdgesTable`
- `docsCount`
- `aliasCount`
- `anchorEdgeCount`
- `sourceCrawlTable`
- `sourceContentTable`

### `pt-snapshot-docs-v1-<snapshotId>`

One row per canonical successful HTML document.

Key:
- `docId` where `docId = Hasher.hash(canonicalURL)`

Stable fields:
- `docId`
- `url`
- `canonicalURL`
- `contentHash`
- `responseCode`
- `contentType`
- `length`
- `fetchedAt`
- `page`

### `pt-snapshot-url-aliases-v1-<snapshotId>`

One row per non-canonical URL relationship exported by the crawler.

Stable fields:
- `sourceUrl`
- `aliasType`
- `targetUrl`
- `targetDocId`

Supported `aliasType` values:
- `redirect`
- `duplicate-content`

### `pt-snapshot-anchor-edges-v1-<snapshotId>`

One row per resolved source-target anchor relation.

Stable fields:
- `sourceUrl`
- `targetUrl`
- `targetDocId`
- `anchorText`

## Resolution Rules

- `docs` rows are exported only for canonical successful HTML pages.
- `url_aliases` resolves duplicate-content aliases to the canonical URL recorded by the crawler.
- `url_aliases` resolves redirect aliases to the crawled redirect target when available.
- `anchor_edges` resolves anchor targets to exported canonical docs only.
- Unresolved pending anchors are intentionally not exported into the stable snapshot contract.

## Non-Contract Internal Tables

Downstream consumers should not depend on:

- `pt-crawl`
- `pt-content`
- `pt-hosts`
- `pt-pending-anchors`
- `pt-fetch-errors`
- `pt-frontier`
- `pt-crawl-meta`
- `pt-crawl-metrics`
- dynamic `anchor:<sourceHash>` columns in crawler rows

## Caveats

- When a snapshot table would contain zero data rows, the underlying KVS may not materialize
  that table name as a physical table. In that case, treat the manifest counts as authoritative
  and skip reading that surface when its count is `0`.
- `targetDocId` is populated only when the target resolves to an exported canonical doc in
  the same snapshot.
