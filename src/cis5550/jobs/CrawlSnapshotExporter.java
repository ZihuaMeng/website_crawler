package cis5550.jobs;

import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;
import cis5550.tools.Hasher;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

public class CrawlSnapshotExporter {

    private static final String CRAWL_TABLE = "pt-crawl";
    private static final String CONTENT_TABLE = "pt-content";
    private static final String PENDING_ANCHOR_TABLE = "pt-pending-anchors";
    private static final String MANIFEST_TABLE = "pt-snapshot-manifests-v1";

    private static final String DOCS_TABLE_PREFIX = "pt-snapshot-docs-v1-";
    private static final String URL_ALIASES_TABLE_PREFIX = "pt-snapshot-url-aliases-v1-";
    private static final String ANCHOR_EDGES_TABLE_PREFIX = "pt-snapshot-anchor-edges-v1-";
    private static final String TEMP_SUFFIX = "-tmp";

    private static final String URL_COL = "url";
    private static final String RESPONSE_CODE_COL = "responseCode";
    private static final String CONTENT_TYPE_COL = "contentType";
    private static final String LENGTH_COL = "length";
    private static final String PAGE_COL = "page";
    private static final String CANONICAL_URL_COL = "canonicalURL";
    private static final String CONTENT_HASH_COL = "contentHash";
    private static final String FETCHED_AT_COL = "fetchedAt";
    private static final String REDIRECT_TARGET_URL_COL = "redirectTargetURL";

    private static final String SCHEMA_VERSION = "crawl-snapshot-v1";
    private static final String STATUS_COMPLETE = "complete";
    private static final String ALIAS_TYPE_DUPLICATE = "duplicate-content";
    private static final String ALIAS_TYPE_REDIRECT = "redirect";

    public static void main(String[] args) throws Exception {
        if (args == null || args.length < 1 || args[0] == null || args[0].trim().isEmpty()) {
            System.err.println("Usage: CrawlSnapshotExporter <kvsCoordinator>");
            System.exit(1);
            return;
        }

        KVSClient kvs = new KVSClient(args[0].trim());
        String snapshotId = exportSnapshot(kvs);
        System.out.println(snapshotId);
    }

    public static String exportSnapshot(KVSClient kvs) throws Exception {
        String snapshotId = buildSnapshotId();
        exportSnapshot(kvs, snapshotId);
        return snapshotId;
    }

    public static void exportSnapshot(KVSClient kvs, String snapshotId) throws Exception {
        if (kvs == null) {
            throw new IllegalArgumentException("kvs must not be null");
        }
        if (snapshotId == null || snapshotId.isBlank()) {
            throw new IllegalArgumentException("snapshotId must not be blank");
        }

        String docsTable = DOCS_TABLE_PREFIX + snapshotId;
        String aliasesTable = URL_ALIASES_TABLE_PREFIX + snapshotId;
        String anchorEdgesTable = ANCHOR_EDGES_TABLE_PREFIX + snapshotId;

        String docsTempTable = docsTable + TEMP_SUFFIX;
        String aliasesTempTable = aliasesTable + TEMP_SUFFIX;
        String anchorEdgesTempTable = anchorEdgesTable + TEMP_SUFFIX;

        boolean finalized = false;
        try {
            ExportState state = loadExportState(kvs);

            int docsCount = exportDocs(kvs, docsTempTable, state);
            int aliasCount = exportAliases(kvs, aliasesTempTable, state);
            int anchorEdgeCount = exportAnchorEdges(kvs, anchorEdgesTempTable, state);

            finalizeSnapshotTable(kvs, docsTempTable, docsTable, docsCount);
            finalizeSnapshotTable(kvs, aliasesTempTable, aliasesTable, aliasCount);
            finalizeSnapshotTable(kvs, anchorEdgesTempTable, anchorEdgesTable, anchorEdgeCount);

            Row manifest = new Row(snapshotId);
            manifest.put("schemaVersion", SCHEMA_VERSION);
            manifest.put("status", STATUS_COMPLETE);
            manifest.put("exportedAt", Long.toString(System.currentTimeMillis()));
            manifest.put("docsTable", docsTable);
            manifest.put("urlAliasesTable", aliasesTable);
            manifest.put("anchorEdgesTable", anchorEdgesTable);
            manifest.put("docsCount", Integer.toString(docsCount));
            manifest.put("aliasCount", Integer.toString(aliasCount));
            manifest.put("anchorEdgeCount", Integer.toString(anchorEdgeCount));
            manifest.put("sourceCrawlTable", CRAWL_TABLE);
            manifest.put("sourceContentTable", CONTENT_TABLE);
            kvs.putRow(MANIFEST_TABLE, manifest);
            finalized = true;
        } finally {
            if (!finalized) {
                cleanupSnapshotTable(kvs, docsTempTable);
                cleanupSnapshotTable(kvs, aliasesTempTable);
                cleanupSnapshotTable(kvs, anchorEdgesTempTable);
                cleanupSnapshotTable(kvs, docsTable);
                cleanupSnapshotTable(kvs, aliasesTable);
                cleanupSnapshotTable(kvs, anchorEdgesTable);
            }
        }
    }

    private static ExportState loadExportState(KVSClient kvs) throws Exception {
        Map<String, CrawlRecord> crawlRowsByKey = new LinkedHashMap<>();
        Map<String, CrawlRecord> crawlRowsByUrl = new LinkedHashMap<>();

        Iterator<Row> crawlIter = safeScan(kvs, CRAWL_TABLE);
        while (crawlIter.hasNext()) {
            Row row = crawlIter.next();
            CrawlRecord record = CrawlRecord.from(row);
            crawlRowsByKey.put(record.key, record);
            if (record.url != null && !record.url.isBlank()) {
                crawlRowsByUrl.put(record.url, record);
            }
        }

        Map<String, DocRecord> docsByCanonicalUrl = new LinkedHashMap<>();
        for (CrawlRecord record : crawlRowsByKey.values()) {
            if (record.isCanonicalHtmlDoc()) {
                DocRecord doc = DocRecord.from(record);
                docsByCanonicalUrl.put(doc.canonicalUrl, doc);
            }
        }

        List<Row> pendingAnchorRows = readRows(safeScan(kvs, PENDING_ANCHOR_TABLE));
        return new ExportState(crawlRowsByKey, crawlRowsByUrl, docsByCanonicalUrl, pendingAnchorRows);
    }

    private static int exportDocs(KVSClient kvs, String tableName, ExportState state) throws Exception {
        int count = 0;
        for (DocRecord doc : state.docsByCanonicalUrl.values()) {
            Row row = new Row(doc.docId);
            row.put("docId", doc.docId);
            row.put("url", doc.url);
            row.put("canonicalURL", doc.canonicalUrl);
            row.put("contentHash", doc.contentHash);
            row.put("responseCode", doc.responseCode);
            if (doc.contentType != null) {
                row.put("contentType", doc.contentType);
            }
            if (doc.length != null) {
                row.put("length", doc.length);
            }
            if (doc.fetchedAt != null) {
                row.put("fetchedAt", doc.fetchedAt);
            }
            if (doc.pageBytes != null) {
                row.put("page", doc.pageBytes);
            }
            kvs.putRow(tableName, row);
            count++;
        }
        return count;
    }

    private static int exportAliases(KVSClient kvs, String tableName, ExportState state) throws Exception {
        Map<String, AliasRecord> aliases = new LinkedHashMap<>();
        for (CrawlRecord record : state.crawlRowsByKey.values()) {
            if (record.isDuplicateAlias()) {
                String targetUrl = record.canonicalUrl;
                String targetDocId = resolveTargetDocId(targetUrl, state);
                AliasRecord alias = new AliasRecord(record.url, ALIAS_TYPE_DUPLICATE, targetUrl, targetDocId);
                aliases.put(alias.rowKey(), alias);
            }

            if (record.isRedirectAlias()) {
                String targetUrl = resolveCanonicalTargetUrl(record, state, new LinkedHashSet<>());
                if (targetUrl == null || targetUrl.isBlank()) {
                    targetUrl = record.redirectTargetUrl;
                }
                AliasRecord alias = new AliasRecord(record.url, ALIAS_TYPE_REDIRECT,
                        targetUrl, resolveTargetDocId(targetUrl, state));
                aliases.put(alias.rowKey(), alias);
            }
        }

        int count = 0;
        for (AliasRecord alias : aliases.values()) {
            Row row = new Row(alias.rowKey());
            row.put("sourceUrl", alias.sourceUrl);
            row.put("aliasType", alias.aliasType);
            row.put("targetUrl", alias.targetUrl);
            if (alias.targetDocId != null && !alias.targetDocId.isBlank()) {
                row.put("targetDocId", alias.targetDocId);
            }
            kvs.putRow(tableName, row);
            count++;
        }
        return count;
    }

    private static int exportAnchorEdges(KVSClient kvs, String tableName, ExportState state) throws Exception {
        Map<String, AnchorEdgeRecord> edges = new LinkedHashMap<>();

        for (CrawlRecord targetRecord : state.crawlRowsByKey.values()) {
            collectAnchorEdges(targetRecord.row, targetRecord, state, edges);
        }
        for (Row pendingRow : state.pendingAnchorRows) {
            CrawlRecord targetRecord = state.crawlRowsByKey.get(pendingRow.key());
            if (targetRecord != null) {
                collectAnchorEdges(pendingRow, targetRecord, state, edges);
            }
        }

        int count = 0;
        for (AnchorEdgeRecord edge : edges.values()) {
            Row row = new Row(edge.rowKey());
            row.put("sourceUrl", edge.sourceUrl);
            row.put("targetUrl", edge.targetUrl);
            row.put("targetDocId", edge.targetDocId);
            row.put("anchorText", edge.anchorText);
            kvs.putRow(tableName, row);
            count++;
        }
        return count;
    }

    private static void collectAnchorEdges(Row sourceRow,
                                           CrawlRecord targetRecord,
                                           ExportState state,
                                           Map<String, AnchorEdgeRecord> edges) {
        ResolvedTarget resolvedTarget = resolveAnchorTarget(targetRecord, state);
        if (resolvedTarget == null) {
            return;
        }

        for (String col : sourceRow.columns()) {
            if (col == null || !col.startsWith("anchor:")) {
                continue;
            }
            String sourceHash = col.substring("anchor:".length());
            CrawlRecord sourceRecord = state.crawlRowsByKey.get(sourceHash);
            if (sourceRecord == null || sourceRecord.url == null || sourceRecord.url.isBlank()) {
                continue;
            }

            String anchorText = normalizeAnchorText(sourceRow.get(col));
            if (anchorText.isEmpty()) {
                continue;
            }

            AnchorEdgeRecord edge = new AnchorEdgeRecord(
                    sourceRecord.url,
                    resolvedTarget.targetUrl,
                    resolvedTarget.targetDocId,
                    anchorText
            );
            edges.put(edge.rowKey(), edge);
        }
    }

    private static ResolvedTarget resolveAnchorTarget(CrawlRecord targetRecord, ExportState state) {
        String canonicalTargetUrl = resolveCanonicalTargetUrl(targetRecord, state, new LinkedHashSet<>());
        if (canonicalTargetUrl == null || canonicalTargetUrl.isBlank()) {
            return null;
        }
        DocRecord doc = state.docsByCanonicalUrl.get(canonicalTargetUrl);
        if (doc == null) {
            return null;
        }
        return new ResolvedTarget(canonicalTargetUrl, doc.docId);
    }

    private static String resolveCanonicalTargetUrl(CrawlRecord record,
                                                    ExportState state,
                                                    Set<String> visitedUrls) {
        if (record == null || record.url == null || record.url.isBlank()) {
            return null;
        }
        if (!visitedUrls.add(record.url)) {
            return null;
        }

        if (record.canonicalUrl != null && !record.canonicalUrl.isBlank()) {
            return record.canonicalUrl;
        }
        if (record.redirectTargetUrl != null && !record.redirectTargetUrl.isBlank()) {
            CrawlRecord targetRecord = state.crawlRowsByUrl.get(record.redirectTargetUrl);
            if (targetRecord != null) {
                String resolved = resolveCanonicalTargetUrl(targetRecord, state, visitedUrls);
                if (resolved != null && !resolved.isBlank()) {
                    return resolved;
                }
            }
            return record.redirectTargetUrl;
        }
        if (record.isCanonicalHtmlDoc()) {
            return record.url;
        }
        return null;
    }

    private static String resolveTargetDocId(String targetUrl, ExportState state) {
        if (targetUrl == null || targetUrl.isBlank()) {
            return null;
        }
        DocRecord doc = state.docsByCanonicalUrl.get(targetUrl);
        return doc != null ? doc.docId : null;
    }

    private static void finalizeSnapshotTable(KVSClient kvs,
                                              String tempTable,
                                              String finalTable,
                                              int rowCount) throws Exception {
        if (rowCount <= 0) {
            return;
        }
        boolean renamed = kvs.rename(tempTable, finalTable);
        if (!renamed) {
            throw new IllegalStateException("failed to finalize snapshot table " + finalTable);
        }
    }

    private static void cleanupSnapshotTable(KVSClient kvs, String tableName) {
        try {
            kvs.delete(tableName);
        } catch (Exception ignored) {
        }
    }

    private static Iterator<Row> safeScan(KVSClient kvs, String tableName) {
        try {
            return kvs.scan(tableName);
        } catch (Exception e) {
            return Collections.emptyIterator();
        }
    }

    private static List<Row> readRows(Iterator<Row> iter) {
        List<Row> rows = new ArrayList<>();
        while (iter.hasNext()) {
            rows.add(iter.next());
        }
        return rows;
    }

    private static String normalizeAnchorText(String raw) {
        if (raw == null) {
            return "";
        }
        return raw.replaceAll("\\s+", " ").trim();
    }

    private static String buildSnapshotId() {
        String seed = System.currentTimeMillis() + "|" + System.nanoTime();
        return "snapshot-" + System.currentTimeMillis() + "-" + Hasher.hash(seed).substring(0, 10);
    }

    private static String sha1Hex(byte[] data) {
        if (data == null) {
            return "";
        }
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-1");
            byte[] digest = md.digest(data);
            StringBuilder sb = new StringBuilder();
            for (byte b : digest) {
                sb.append(String.format("%02x", b));
            }
            return sb.toString();
        } catch (Exception e) {
            throw new RuntimeException("failed to hash bytes", e);
        }
    }

    private static boolean isHtml(String contentType) {
        if (contentType == null) {
            return false;
        }
        return contentType.toLowerCase(Locale.ROOT).startsWith("text/html");
    }

    private static class ExportState {
        final Map<String, CrawlRecord> crawlRowsByKey;
        final Map<String, CrawlRecord> crawlRowsByUrl;
        final Map<String, DocRecord> docsByCanonicalUrl;
        final List<Row> pendingAnchorRows;

        ExportState(Map<String, CrawlRecord> crawlRowsByKey,
                    Map<String, CrawlRecord> crawlRowsByUrl,
                    Map<String, DocRecord> docsByCanonicalUrl,
                    List<Row> pendingAnchorRows) {
            this.crawlRowsByKey = crawlRowsByKey;
            this.crawlRowsByUrl = crawlRowsByUrl;
            this.docsByCanonicalUrl = docsByCanonicalUrl;
            this.pendingAnchorRows = pendingAnchorRows;
        }
    }

    private static class CrawlRecord {
        final String key;
        final Row row;
        final String url;
        final String responseCode;
        final String contentType;
        final String length;
        final String canonicalUrl;
        final String contentHash;
        final String fetchedAt;
        final String redirectTargetUrl;
        final byte[] pageBytes;

        CrawlRecord(String key,
                    Row row,
                    String url,
                    String responseCode,
                    String contentType,
                    String length,
                    String canonicalUrl,
                    String contentHash,
                    String fetchedAt,
                    String redirectTargetUrl,
                    byte[] pageBytes) {
            this.key = key;
            this.row = row;
            this.url = url;
            this.responseCode = responseCode;
            this.contentType = contentType;
            this.length = length;
            this.canonicalUrl = canonicalUrl;
            this.contentHash = contentHash;
            this.fetchedAt = fetchedAt;
            this.redirectTargetUrl = redirectTargetUrl;
            this.pageBytes = pageBytes;
        }

        static CrawlRecord from(Row row) {
            byte[] pageBytes = row.columns().contains(PAGE_COL) ? row.getBytes(PAGE_COL) : null;
            return new CrawlRecord(
                    row.key(),
                    row,
                    row.get(URL_COL),
                    row.get(RESPONSE_CODE_COL),
                    row.get(CONTENT_TYPE_COL),
                    row.get(LENGTH_COL),
                    row.get(CANONICAL_URL_COL),
                    row.get(CONTENT_HASH_COL),
                    row.get(FETCHED_AT_COL),
                    row.get(REDIRECT_TARGET_URL_COL),
                    pageBytes
            );
        }

        boolean isCanonicalHtmlDoc() {
            return url != null
                    && !url.isBlank()
                    && pageBytes != null
                    && "200".equals(responseCode)
                    && isHtml(contentType)
                    && url.equals(canonicalUrl);
        }

        boolean isDuplicateAlias() {
            return url != null
                    && !url.isBlank()
                    && canonicalUrl != null
                    && !canonicalUrl.isBlank()
                    && !canonicalUrl.equals(url);
        }

        boolean isRedirectAlias() {
            return url != null
                    && !url.isBlank()
                    && redirectTargetUrl != null
                    && !redirectTargetUrl.isBlank();
        }
    }

    private static class DocRecord {
        final String docId;
        final String url;
        final String canonicalUrl;
        final String contentHash;
        final String responseCode;
        final String contentType;
        final String length;
        final String fetchedAt;
        final byte[] pageBytes;

        DocRecord(String docId,
                  String url,
                  String canonicalUrl,
                  String contentHash,
                  String responseCode,
                  String contentType,
                  String length,
                  String fetchedAt,
                  byte[] pageBytes) {
            this.docId = docId;
            this.url = url;
            this.canonicalUrl = canonicalUrl;
            this.contentHash = contentHash;
            this.responseCode = responseCode;
            this.contentType = contentType;
            this.length = length;
            this.fetchedAt = fetchedAt;
            this.pageBytes = pageBytes;
        }

        static DocRecord from(CrawlRecord record) {
            String canonicalUrl = record.canonicalUrl != null ? record.canonicalUrl : record.url;
            String contentHash = (record.contentHash != null && !record.contentHash.isBlank())
                    ? record.contentHash
                    : sha1Hex(record.pageBytes);
            return new DocRecord(
                    Hasher.hash(canonicalUrl),
                    record.url,
                    canonicalUrl,
                    contentHash,
                    record.responseCode,
                    record.contentType,
                    record.length,
                    record.fetchedAt,
                    record.pageBytes
            );
        }
    }

    private static class AliasRecord {
        final String sourceUrl;
        final String aliasType;
        final String targetUrl;
        final String targetDocId;

        AliasRecord(String sourceUrl, String aliasType, String targetUrl, String targetDocId) {
            this.sourceUrl = sourceUrl;
            this.aliasType = aliasType;
            this.targetUrl = targetUrl;
            this.targetDocId = targetDocId;
        }

        String rowKey() {
            return Hasher.hash(sourceUrl + "|" + aliasType + "|" + targetUrl);
        }
    }

    private static class AnchorEdgeRecord {
        final String sourceUrl;
        final String targetUrl;
        final String targetDocId;
        final String anchorText;

        AnchorEdgeRecord(String sourceUrl, String targetUrl, String targetDocId, String anchorText) {
            this.sourceUrl = sourceUrl;
            this.targetUrl = targetUrl;
            this.targetDocId = targetDocId;
            this.anchorText = anchorText;
        }

        String rowKey() {
            return Hasher.hash(sourceUrl + "|" + targetUrl + "|" + anchorText);
        }
    }

    private static class ResolvedTarget {
        final String targetUrl;
        final String targetDocId;

        ResolvedTarget(String targetUrl, String targetDocId) {
            this.targetUrl = targetUrl;
            this.targetDocId = targetDocId;
        }
    }
}
