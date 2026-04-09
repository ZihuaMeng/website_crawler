package cis5550.jobs;

import cis5550.flame.FlameContext;
import cis5550.flame.FlamePair;
import cis5550.flame.FlamePairRDD;
import cis5550.flame.FlameRDD;
import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;
import cis5550.tools.Hasher;
import cis5550.tools.URLParser;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.Serializable;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class Crawler {

    private static final String CRAWL_TABLE = "pt-crawl";
    private static final String HOST_TABLE = "pt-hosts";
    private static final String CONTENT_TABLE = "pt-content"; // EC1
    private static final String PENDING_ANCHOR_TABLE = "pt-pending-anchors"; // EC3 staging
    private static final String FETCH_ERROR_TABLE = "pt-fetch-errors";
    private static final String FRONTIER_TABLE = "pt-frontier";
    private static final String META_TABLE = "pt-crawl-meta";
    private static final String METRICS_TABLE = "pt-crawl-metrics";
    private static final String META_ROW = "state";
    private static final int FRONTIER_CHECKPOINT_INTERVAL = 5;

    private static final String USER_AGENT = "cis5550-crawler";

    private static final String ATTEMPTED_COL = "attempted";
    private static final String URL_COL = "url";
    private static final String RESPONSE_CODE_COL = "responseCode";
    private static final String CONTENT_TYPE_COL = "contentType";
    private static final String LENGTH_COL = "length";
    private static final String PAGE_COL = "page";
    private static final String CANONICAL_URL_COL = "canonicalURL";
    private static final String CONTENT_HASH_COL = "contentHash";
    private static final String FETCHED_AT_COL = "fetchedAt";
    private static final String REDIRECT_TARGET_URL_COL = "redirectTargetURL";

    private static final String STAGE_ROBOTS_FETCH = "robots-fetch";
    private static final String STAGE_HEAD_REQUEST = "head-request";
    private static final String STAGE_GET_REQUEST = "get-request";
    private static final long HOT_REQUEUE_SLEEP_CAP_MILLIS = 250L;

    private static final Set<Integer> REDIRECT_CODES = Set.of(301, 302, 303, 307, 308);
    private static final Set<String> OBSERVABLE_FETCH_STAGES = Set.of(
            STAGE_ROBOTS_FETCH, STAGE_HEAD_REQUEST, STAGE_GET_REQUEST
    );
    private static final Set<String> FILTERED_SUFFIXES = Set.of(
            ".jpg", ".jpeg", ".gif", ".png", ".txt"
    );

    private static final Pattern A_TAG_PATTERN = Pattern.compile(
            "(?is)<\\s*a\\b([^>]*)>(.*?)<\\s*/\\s*a\\s*>");
    private static final Pattern HREF_ATTR_PATTERN = Pattern.compile(
            "(?is)\\bhref\\s*=\\s*(\"([^\"]*)\"|'([^']*)'|([^\\s>]+))");
    private static final Pattern ANY_OPEN_A_TAG_PATTERN = Pattern.compile(
            "(?is)<\\s*a\\b([^>]*)>");

    public static void run(FlameContext ctx, String[] args) throws Exception {
        if (args == null || args.length < 1 || args.length > 4 || args[0] == null || args[0].trim().isEmpty()) {
            ctx.output("ERROR: usage: Crawler <seedURL> [blacklistTable] [pageLimit]");
            return;
        }

        final String kvsCoordinator = ctx.getKVS().getCoordinator();

        // args[1]: blacklist table name (use "-" or omit for none)
        final String blacklistArg = (args.length >= 2) ? args[1] : null;
        final String blacklistTable = (blacklistArg != null && !blacklistArg.equals("-") && !blacklistArg.isBlank())
                ? blacklistArg : null;
        final List<String> blacklistPatterns = loadBlacklistPatterns(ctx.getKVS(), blacklistTable);

        // args[2]: optional page limit (0 or omit for unlimited)
        final int pageLimit = parsePageLimit(args.length >= 3 ? args[2] : null);

        String seed = normalizeSeedUrl(args[0]);
        if (seed == null) {
            ctx.output("ERROR: invalid seed URL");
            return;
        }
        if (matchesBlacklist(seed, blacklistPatterns)) {
            ctx.output("OK");
            return;
        }

        FlameRDD urlQueue;
        int iteration;

        // NEW FEATURE: save and load frontier URLs for better resuming after failure or stop
        List<String> savedFrontier = loadFrontier(ctx.getKVS());
        if (!savedFrontier.isEmpty()) {
            System.out.println("[Crawler] Resuming from saved frontier (" + savedFrontier.size() + " URLs)");
            urlQueue = ctx.parallelize(savedFrontier);
            iteration = loadIteration(ctx.getKVS());
            int alreadyCrawled = ctx.getKVS().count(CRAWL_TABLE);
            System.out.println("[Crawler] Already crawled: " + alreadyCrawled + ", resuming at iteration " + iteration);
        } else {
            System.out.println("[Crawler] Fresh crawl from seed: " + seed);
            urlQueue = ctx.parallelize(List.of(seed));
            iteration = 0;
        }

        while (urlQueue.count() > 0) {
            // Check page limit before processing the next frontier batch
            if (pageLimit > 0) {
                int crawled = ctx.getKVS().count(CRAWL_TABLE);
                if (crawled >= pageLimit) {
                    System.out.println("[Crawler] Page limit reached: " + crawled + " >= " + pageLimit);
                    break;
                }
            }

            FlameRDD nextQueue = urlQueue.flatMap(url -> processUrl(url, kvsCoordinator, blacklistPatterns, pageLimit));
            urlQueue.destroy();
            FrontierBatch frontierBatch = dedupeFrontierBatch(nextQueue);
            urlQueue = frontierBatch.urls;
            iteration++;
            long checkpointSaveMillis = 0L;

            // Checkpoint frontier and metadata periodically
            if (iteration % FRONTIER_CHECKPOINT_INTERVAL == 0) {
                long checkpointStart = System.currentTimeMillis();
                saveFrontier(ctx.getKVS(), urlQueue);
                checkpointSaveMillis = System.currentTimeMillis() - checkpointStart;
                saveMetadata(ctx.getKVS(), iteration, pageLimit);
                System.out.println("[Crawler] Checkpoint at iteration " + iteration
                        + ", crawled=" + ctx.getKVS().count(CRAWL_TABLE)
                        + ", frontier=" + urlQueue.count());
            }
            writeIterationMetrics(ctx.getKVS(), iteration, frontierBatch.beforeDedupCount,
                    frontierBatch.afterDedupCount, checkpointSaveMillis);

            try {
                Thread.sleep(50);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            }
        }

        // Save frontier for resume or clear if all done
        int finalCount = ctx.getKVS().count(CRAWL_TABLE);
        boolean frontierEmpty = urlQueue.count() == 0;
        if (frontierEmpty) {
            clearFrontier(ctx.getKVS());
            ctx.getKVS().put(META_TABLE, META_ROW, "status", "completed");
        } else {
            saveFrontier(ctx.getKVS(), urlQueue);
            ctx.getKVS().put(META_TABLE, META_ROW, "status", "paused");
        }
        urlQueue.destroy();
        saveMetadata(ctx.getKVS(), iteration, pageLimit);
        ctx.output("OK (crawled " + finalCount + " pages)");
    }

    // NEW FEATURE: Add support for page limit argument
    // 
    private static int parsePageLimit(String arg) {
        if (arg == null || arg.isBlank() || arg.equals("-")) {
            return 0;
        }
        try {
            int value = Integer.parseInt(arg.trim());
            return Math.max(0, value);
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    // NEW FEATURE: Frontier persistence helpers
    private static void saveFrontier(KVSClient kvs, FlameRDD urlQueue) {
        try {
            // Collect URLs from RDD and write each as a row in pt-frontier
            List<String> urls = urlQueue.collect();
            // Clear old frontier first
            clearFrontier(kvs);
            for (int i = 0; i < urls.size(); i++) {
                kvs.put(FRONTIER_TABLE, String.valueOf(i), "url", urls.get(i));
            }
        } catch (Exception e) {
            System.err.println("[Crawler] WARNING: failed to save frontier: " + e.getMessage());
        }
    }

    private static List<String> loadFrontier(KVSClient kvs) {
        List<String> urls = new ArrayList<>();
        try {
            if (kvs.count(FRONTIER_TABLE) == 0) {
                return urls;
            }
            Iterator<Row> iter = kvs.scan(FRONTIER_TABLE);
            while (iter.hasNext()) {
                Row row = iter.next();
                String url = row.get("url");
                if (url != null && !url.isBlank()) {
                    urls.add(url);
                }
            }
        } catch (Exception e) {
            // Table doesn't exist or is empty — fresh start
        }
        return urls;
    }

    private static void clearFrontier(KVSClient kvs) {
        try {
            kvs.delete(FRONTIER_TABLE);
        } catch (Exception e) {
            // Ignore — table may not exist
        }
    }

    // NEW FEATURE: Metadata checkpoint helpers
    private static void saveMetadata(KVSClient kvs, int iteration, int pageLimit) {
        try {
            kvs.put(META_TABLE, META_ROW, "iteration", String.valueOf(iteration));
            kvs.put(META_TABLE, META_ROW, "pageLimit", String.valueOf(pageLimit));
            kvs.put(META_TABLE, META_ROW, "crawled", String.valueOf(kvs.count(CRAWL_TABLE)));
            kvs.put(META_TABLE, META_ROW, "timestamp", String.valueOf(System.currentTimeMillis()));
            kvs.put(META_TABLE, META_ROW, "status", "running");
        } catch (Exception e) {
            System.err.println("[Crawler] WARNING: failed to save metadata: " + e.getMessage());
        }
    }

    private static int loadIteration(KVSClient kvs) {
        try {
            byte[] val = kvs.get(META_TABLE, META_ROW, "iteration");
            if (val != null) {
                return Integer.parseInt(new String(val).trim());
            }
        } catch (Exception e) {
            // Ignore
        }
        return 0;
    }

    private static FrontierBatch dedupeFrontierBatch(FlameRDD nextQueue) throws Exception {
        FlameRDD normalizedQueue = nextQueue.flatMap(url -> {
            String normalized = normalizeSeedUrl(url);
            return normalized == null ? Collections.emptyList() : List.of(normalized);
        });
        nextQueue.destroy();

        int beforeDedupCount = normalizedQueue.count();

        FlamePairRDD keyedQueue = normalizedQueue.mapToPair(url ->
                new FlamePair(Hasher.hash(url), encodeFrontierBucket(url)));
        normalizedQueue.destroy();

        FlamePairRDD dedupedBuckets = keyedQueue.foldByKey("",
                (left, right) -> mergeFrontierBuckets(left, right));
        keyedQueue.destroy();

        FlameRDD dedupedQueue = dedupedBuckets.flatMap(pair -> decodeFrontierBucket(pair._2()));
        dedupedBuckets.destroy();

        int afterDedupCount = dedupedQueue.count();
        return new FrontierBatch(dedupedQueue, beforeDedupCount, afterDedupCount);
    }

    private static String encodeFrontierBucket(String normalizedUrl) {
        if (normalizedUrl == null || normalizedUrl.isBlank()) {
            return "";
        }
        return Base64.getUrlEncoder().withoutPadding()
                .encodeToString(normalizedUrl.getBytes(StandardCharsets.UTF_8));
    }

    private static String mergeFrontierBuckets(String left, String right) {
        LinkedHashSet<String> values = new LinkedHashSet<>();
        addEncodedFrontierValues(values, left);
        addEncodedFrontierValues(values, right);
        return String.join("\n", values);
    }

    private static void addEncodedFrontierValues(Set<String> values, String encodedBucket) {
        if (encodedBucket == null || encodedBucket.isBlank()) {
            return;
        }
        for (String part : encodedBucket.split("\n")) {
            if (part != null && !part.isBlank()) {
                values.add(part);
            }
        }
    }

    private static Iterable<String> decodeFrontierBucket(String encodedBucket) {
        if (encodedBucket == null || encodedBucket.isBlank()) {
            return Collections.emptyList();
        }
        List<String> urls = new ArrayList<>();
        for (String encoded : encodedBucket.split("\n")) {
            if (encoded == null || encoded.isBlank()) {
                continue;
            }
            byte[] decoded = Base64.getUrlDecoder().decode(encoded);
            String url = new String(decoded, StandardCharsets.UTF_8);
            if (!url.isBlank()) {
                urls.add(url);
            }
        }
        return urls;
    }

    private static void writeIterationMetrics(KVSClient kvs,
                                              int iteration,
                                              int frontierBeforeDedup,
                                              int frontierAfterDedup,
                                              long checkpointSaveMillis) {
        try {
            Row metricsRow = new Row(String.format(Locale.ROOT, "%08d", iteration));
            metricsRow.put("iteration", Integer.toString(iteration));
            metricsRow.put("timestamp", Long.toString(System.currentTimeMillis()));
            metricsRow.put("frontierBeforeDedup", Integer.toString(frontierBeforeDedup));
            metricsRow.put("frontierAfterDedup", Integer.toString(frontierAfterDedup));
            metricsRow.put("dedupDropped", Integer.toString(Math.max(0, frontierBeforeDedup - frontierAfterDedup)));
            metricsRow.put("crawled", Integer.toString(kvs.count(CRAWL_TABLE)));
            metricsRow.put("checkpointSaveMillis", Long.toString(Math.max(0L, checkpointSaveMillis)));
            kvs.putRow(METRICS_TABLE, metricsRow);
        } catch (Exception e) {
            System.err.println("[Crawler] WARNING: failed to write metrics: " + e.getMessage());
        }
    }

    // FIX #2: Top-level try-catch so a single URL's network/parse error
    //         cannot kill the entire Flame job.
    private static Iterable<String> processUrl(String rawUrl,
                                               String kvsCoordinator,
                                               List<String> blacklistPatterns,
                                               int pageLimit) {
        try {
            return processUrlInner(rawUrl, kvsCoordinator, blacklistPatterns, pageLimit);
        } catch (Exception e) {
            return Collections.emptyList();
        }
    }

    private static Iterable<String> processUrlInner(String rawUrl,
                                                    String kvsCoordinator,
                                                    List<String> blacklistPatterns,
                                                    int pageLimit) throws Exception {
        KVSClient kvs = null;
        String url = null;
        ParsedUrl parsed = null;
        String hostKey = null;
        String stage = "init";

        try {
            if (rawUrl == null) {
                return Collections.emptyList();
            }

            url = normalizeSeedUrl(rawUrl);
            if (url == null || matchesBlacklist(url, blacklistPatterns)) {
                return Collections.emptyList();
            }

            kvs = new KVSClient(kvsCoordinator);

            // Check page limit before doing any work for this URL
            if (pageLimit > 0 && kvs.count(CRAWL_TABLE) >= pageLimit) {
                return Collections.emptyList();
            }

            String urlKey = Hasher.hash(url);

            Row existing = kvs.getRow(CRAWL_TABLE, urlKey);
            if (existing != null && existing.get(ATTEMPTED_COL) != null) {
                return Collections.emptyList();
            }

            parsed = parseNormalizedUrl(url);
            if (parsed == null) {
                return Collections.emptyList();
            }

            hostKey = buildHostKey(parsed);

            stage = STAGE_ROBOTS_FETCH;
            HostState hostState = ensureRobotsFetched(kvs, parsed, hostKey);
            if (hostState == null) {
                hostState = new HostState();
            }

            if (!isAllowedByRobots(hostState, parsed.path)) {
                return Collections.emptyList();
            }

            long remainingDelayMillis = remainingDelayBeforeHeadMillis(hostState);
            if (remainingDelayMillis > 0) {
                handleDelayedUrl(kvs, hostKey, hostState, remainingDelayMillis);
                if (remainingDelayBeforeHeadMillis(hostState) > 0) {
                    return List.of(url);
                }
            }

            stage = STAGE_HEAD_REQUEST;
            HttpResult head = doRequest("HEAD", url, false);

            Row crawlRow = (existing != null) ? existing : new Row(urlKey);
            crawlRow.put(URL_COL, url);
            crawlRow.put(ATTEMPTED_COL, "1");
            mergePendingAnchorsIntoCrawlRow(kvs, urlKey, crawlRow);

            if (head.contentType != null) {
                crawlRow.put(CONTENT_TYPE_COL, head.contentType);
            }
            if (head.contentLength != null) {
                crawlRow.put(LENGTH_COL, head.contentLength);
            }

            updateHostAfterRequest(kvs, hostKey, hostState, url);

            if (REDIRECT_CODES.contains(head.statusCode)) {
                crawlRow.put(RESPONSE_CODE_COL, Integer.toString(head.statusCode));
                String location = getHeaderIgnoreCase(head.headers, "Location");
                String redirected = normalizeUrl(location, url);
                if (redirected != null) {
                    crawlRow.put(REDIRECT_TARGET_URL_COL, redirected);
                }
                kvs.putRow(CRAWL_TABLE, crawlRow);
                if (redirected != null && !matchesBlacklist(redirected, blacklistPatterns)) {
                    return List.of(redirected);
                }
                return Collections.emptyList();
            }

            if (head.statusCode != 200) {
                crawlRow.put(RESPONSE_CODE_COL, Integer.toString(head.statusCode));
                kvs.putRow(CRAWL_TABLE, crawlRow);
                return Collections.emptyList();
            }

            if (!isHtml(head.contentType)) {
                crawlRow.put(RESPONSE_CODE_COL, Integer.toString(head.statusCode));
                kvs.putRow(CRAWL_TABLE, crawlRow);
                return Collections.emptyList();
            }

            stage = STAGE_GET_REQUEST;
            HttpResult get = doRequest("GET", url, false);
            updateHostAfterRequest(kvs, hostKey, hostState, url);
            crawlRow.put(RESPONSE_CODE_COL, Integer.toString(get.statusCode));

            if (get.statusCode != 200) {
                kvs.putRow(CRAWL_TABLE, crawlRow);
                return Collections.emptyList();
            }

            String contentHash = hashBytesSHA1(get.body);
            crawlRow.put(CONTENT_HASH_COL, contentHash);
            crawlRow.put(FETCHED_AT_COL, Long.toString(System.currentTimeMillis()));
            Row contentRow = kvs.getRow(CONTENT_TABLE, contentHash);
            if (contentRow == null) {
                Row newContentRow = new Row(contentHash);
                newContentRow.put(CANONICAL_URL_COL, url);
                kvs.putRow(CONTENT_TABLE, newContentRow);
                crawlRow.put(CANONICAL_URL_COL, url);
                crawlRow.put(PAGE_COL, get.body);
            } else {
                String canonical = contentRow.get(CANONICAL_URL_COL);
                if (canonical != null) {
                    crawlRow.put(CANONICAL_URL_COL, canonical);
                } else {
                    crawlRow.put(CANONICAL_URL_COL, url);
                }
            }

            kvs.putRow(CRAWL_TABLE, crawlRow);

            String pageText = new String(get.body, StandardCharsets.ISO_8859_1);
            ExtractionResult extraction = extractLinksAndAnchors(pageText, url);

            writeAnchorTexts(kvs, extraction.anchorTextsByTarget, url);

            LinkedHashSet<String> nextUrls = new LinkedHashSet<>();
            for (String candidate : extraction.normalizedLinks) {
                if (candidate != null && !matchesBlacklist(candidate, blacklistPatterns)) {
                    nextUrls.add(candidate);
                }
            }
            return new ArrayList<>(nextUrls);
        } catch (Exception e) {
            recordFetchFailureBestEffort(kvs, rawUrl, url, parsed, hostKey, stage, e);
            return Collections.emptyList();
        }
    }

    private static List<String> loadBlacklistPatterns(KVSClient kvs, String blacklistTable) throws Exception {
        if (blacklistTable == null || blacklistTable.isBlank()) {
            return Collections.emptyList();
        }
        List<String> patterns = new ArrayList<>();
        Iterator<Row> iter = kvs.scan(blacklistTable);
        while (iter.hasNext()) {
            Row r = iter.next();
            String p = r.get("pattern");
            if (p != null && !p.isBlank()) {
                patterns.add(p.trim());
            }
        }
        return patterns;
    }

    private static HostState ensureRobotsFetched(KVSClient kvs, ParsedUrl parsed, String hostKey) throws Exception {
        Row hostRow = kvs.getRow(HOST_TABLE, hostKey);
        if (hostRow != null && hostRow.get("robotsFetched") != null) {
            return hostStateFromRow(hostRow);
        }

        String robotsUrl = buildRobotsUrl(parsed);
        HttpResult robotsResult = doRequest("GET", robotsUrl, false);

        Row updated = (hostRow != null) ? hostRow : new Row(hostKey);
        updated.put("robotsFetched", "1");
        updated.put("lastRobotsFetchTime", Long.toString(System.currentTimeMillis()));
        updated.put("robotsUrl", robotsUrl);
        updated.put("robotsStatusCode", Integer.toString(robotsResult.statusCode));
        updated.put("robotsFetchError", "0");
        updated.put("robotsFetchErrorTime", "");
        updated.put("robotsFetchErrorClass", "");
        updated.put("robotsFetchErrorMessage", "");
        if (robotsResult.contentType != null) {
            updated.put("robotsContentType", robotsResult.contentType);
        }
        if (robotsResult.contentLength != null) {
            updated.put("robotsContentLength", robotsResult.contentLength);
        }

        if (robotsResult.statusCode == 200 && robotsResult.body != null) {
            String robotsText = new String(robotsResult.body, StandardCharsets.UTF_8);
            updated.put("robotsBody", robotsText);
            RobotsInfo info = parseRobots(robotsText);
            if (info.crawlDelaySeconds != null) {
                updated.put("crawlDelaySeconds", Double.toString(info.crawlDelaySeconds));
            }
        }

        kvs.putRow(HOST_TABLE, updated);
        return hostStateFromRow(updated);
    }

    private static HostState hostStateFromRow(Row hostRow) {
        HostState state = new HostState();
        if (hostRow == null) {
            return state;
        }
        state.robotsBody = hostRow.get("robotsBody");

        String delay = hostRow.get("crawlDelaySeconds");
        if (delay != null) {
            try {
                state.crawlDelaySeconds = Double.parseDouble(delay);
            } catch (NumberFormatException ignored) {
                state.crawlDelaySeconds = null;
            }
        }

        String lastTime = hostRow.get("lastRequestTime");
        if (lastTime != null) {
            try {
                state.lastRequestTimeMillis = Long.parseLong(lastTime);
            } catch (NumberFormatException ignored) {
                state.lastRequestTimeMillis = null;
            }
        }

        state.lastRequestUrl = hostRow.get("lastRequestUrl");
        return state;
    }

    // FIX #3: "Has section with no rules" means allow-all; only fall back
    //         to wildcard when there is NO section for our crawler at all.
    private static boolean isAllowedByRobots(HostState hostState, String path) {
        if (hostState == null || hostState.robotsBody == null) {
            return true;
        }

        RobotsInfo info = parseRobots(hostState.robotsBody);
        List<RobotsRule> rules;
        if (info.hasCrawlerSection) {
            rules = info.rulesForCrawler;
        } else {
            rules = info.rulesForWildcard;
        }

        for (RobotsRule rule : rules) {
            if (path.startsWith(rule.prefix)) {
                return rule.allow;
            }
        }
        return true;
    }

    private static boolean mustDelayBeforeHead(HostState hostState) {
        return remainingDelayBeforeHeadMillis(hostState) > 0;
    }

    private static long remainingDelayBeforeHeadMillis(HostState hostState) {
        if (hostState == null || hostState.lastRequestTimeMillis == null) {
            return 0L;
        }
        long nextAllowedAtMillis = computeNextAllowedAtMillis(hostState, hostState.lastRequestTimeMillis);
        long remaining = nextAllowedAtMillis - System.currentTimeMillis();
        return Math.max(0L, remaining);
    }

    private static long computeNextAllowedAtMillis(HostState hostState, long referenceTimeMillis) {
        double delaySeconds = (hostState != null && hostState.crawlDelaySeconds != null)
                ? hostState.crawlDelaySeconds : 1.0;
        long minGapMillis = (long) Math.ceil(delaySeconds * 1000.0);
        return referenceTimeMillis + minGapMillis;
    }

    private static void handleDelayedUrl(KVSClient kvs,
                                         String hostKey,
                                         HostState hostState,
                                         long remainingDelayMillis) throws Exception {
        updateHostDelayMetadata(kvs, hostKey, hostState);
        long sleepMillis = Math.min(remainingDelayMillis, HOT_REQUEUE_SLEEP_CAP_MILLIS);
        if (sleepMillis <= 0) {
            return;
        }
        try {
            Thread.sleep(sleepMillis);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
        updateHostDelayMetadata(kvs, hostKey, hostState);
    }

    private static void updateHostDelayMetadata(KVSClient kvs,
                                                String hostKey,
                                                HostState hostState) throws Exception {
        if (kvs == null || hostKey == null || hostState == null || hostState.lastRequestTimeMillis == null) {
            return;
        }
        Row hostRow = kvs.getRow(HOST_TABLE, hostKey);
        Row updated = (hostRow != null) ? hostRow : new Row(hostKey);
        updated.put("nextAllowedAt", Long.toString(computeNextAllowedAtMillis(hostState, hostState.lastRequestTimeMillis)));
        kvs.putRow(HOST_TABLE, updated);
    }

    private static void updateHostAfterRequest(KVSClient kvs, String hostKey, HostState hostState, String url) throws Exception {
        long now = System.currentTimeMillis();
        Row hostRow = kvs.getRow(HOST_TABLE, hostKey);
        Row updated = (hostRow != null) ? hostRow : new Row(hostKey);
        updated.put("lastRequestTime", Long.toString(now));
        updated.put("lastRequestUrl", url);
        if (hostState != null && hostState.crawlDelaySeconds != null) {
            updated.put("crawlDelaySeconds", Double.toString(hostState.crawlDelaySeconds));
        }
        updated.put("nextAllowedAt", Long.toString(computeNextAllowedAtMillis(hostState, now)));
        kvs.putRow(HOST_TABLE, updated);
    }

    private static void recordFetchFailureBestEffort(KVSClient kvs,
                                                     String rawUrl,
                                                     String normalizedUrl,
                                                     ParsedUrl parsed,
                                                     String hostKey,
                                                     String stage,
                                                     Exception e) {
        if (kvs == null || e == null || stage == null || !OBSERVABLE_FETCH_STAGES.contains(stage)) {
            return;
        }

        try {
            long now = System.currentTimeMillis();
            String requestUrl = requestUrlForStage(stage, normalizedUrl, parsed);
            String method = requestMethodForStage(stage);
            String message = compactExceptionMessage(e);

            Row errorRow = new Row(buildFetchErrorKey(rawUrl, requestUrl, stage, now));
            errorRow.put("timestamp", Long.toString(now));
            errorRow.put("stage", stage);
            errorRow.put("exceptionClass", e.getClass().getName());
            if (rawUrl != null) {
                errorRow.put("rawUrl", rawUrl);
            }
            if (normalizedUrl != null) {
                errorRow.put("contextUrl", normalizedUrl);
            }
            if (requestUrl != null) {
                errorRow.put("requestUrl", requestUrl);
            }
            if (hostKey != null) {
                errorRow.put("hostKey", hostKey);
            }
            if (method != null) {
                errorRow.put("method", method);
            }
            if (!message.isEmpty()) {
                errorRow.put("message", message);
            }
            kvs.putRow(FETCH_ERROR_TABLE, errorRow);

            if (hostKey != null) {
                updateHostFailureMetadata(kvs, hostKey, requestUrl, stage, method, now, message, parsed, e);
            }
        } catch (Exception ignored) {
        }
    }

    private static void updateHostFailureMetadata(KVSClient kvs,
                                                  String hostKey,
                                                  String requestUrl,
                                                  String stage,
                                                  String method,
                                                  long now,
                                                  String message,
                                                  ParsedUrl parsed,
                                                  Exception e) throws Exception {
        Row hostRow = kvs.getRow(HOST_TABLE, hostKey);
        Row updated = (hostRow != null) ? hostRow : new Row(hostKey);
        updated.put("lastFetchErrorTime", Long.toString(now));
        updated.put("lastFetchErrorStage", stage);
        updated.put("lastFetchErrorClass", e.getClass().getName());
        updated.put("lastFetchErrorMessage", message);
        if (requestUrl != null) {
            updated.put("lastFetchErrorUrl", requestUrl);
        }
        if (method != null) {
            updated.put("lastFetchErrorMethod", method);
        }

        if (STAGE_ROBOTS_FETCH.equals(stage)) {
            updated.put("lastRobotsFetchTime", Long.toString(now));
            updated.put("robotsFetchError", "1");
            updated.put("robotsFetchErrorTime", Long.toString(now));
            updated.put("robotsFetchErrorClass", e.getClass().getName());
            updated.put("robotsFetchErrorMessage", message);
            if (parsed != null) {
                updated.put("robotsUrl", buildRobotsUrl(parsed));
            }
        }

        kvs.putRow(HOST_TABLE, updated);
    }

    private static String requestUrlForStage(String stage, String normalizedUrl, ParsedUrl parsed) {
        if (STAGE_ROBOTS_FETCH.equals(stage)) {
            return buildRobotsUrl(parsed);
        }
        if (STAGE_HEAD_REQUEST.equals(stage) || STAGE_GET_REQUEST.equals(stage)) {
            return normalizedUrl;
        }
        return null;
    }

    private static String requestMethodForStage(String stage) {
        if (STAGE_HEAD_REQUEST.equals(stage)) {
            return "HEAD";
        }
        if (STAGE_ROBOTS_FETCH.equals(stage) || STAGE_GET_REQUEST.equals(stage)) {
            return "GET";
        }
        return null;
    }

    private static String buildFetchErrorKey(String rawUrl, String requestUrl, String stage, long timestampMillis) {
        String seed = safeString(rawUrl) + "|" + safeString(requestUrl) + "|" + safeString(stage)
                + "|" + timestampMillis + "|" + Thread.currentThread().getName() + "|" + System.nanoTime();
        return Hasher.hash(seed);
    }

    private static String compactExceptionMessage(Exception e) {
        if (e == null || e.getMessage() == null) {
            return "";
        }
        return e.getMessage().replaceAll("\\s+", " ").trim();
    }

    private static String safeString(String value) {
        return (value != null) ? value : "";
    }

    private static String buildRobotsUrl(ParsedUrl parsed) {
        if (parsed == null || parsed.protocol == null || parsed.host == null) {
            return null;
        }
        return parsed.protocol + "://" + parsed.host + ":" + parsed.port + "/robots.txt";
    }

    private static HttpResult doRequest(String method, String urlString, boolean followRedirects) throws Exception {
        URL url = new URL(urlString);
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        try {
            conn.setInstanceFollowRedirects(followRedirects);
            conn.setRequestMethod(method);
            conn.setRequestProperty("User-Agent", USER_AGENT);
            conn.setConnectTimeout(5000);
            conn.setReadTimeout(5000);
            conn.connect();

            int status = conn.getResponseCode();
            Map<String, String> headers = new LinkedHashMap<>();
            for (Map.Entry<String, List<String>> e : conn.getHeaderFields().entrySet()) {
                if (e.getKey() != null && e.getValue() != null && !e.getValue().isEmpty()) {
                    headers.put(e.getKey(), e.getValue().get(0));
                }
            }

            byte[] body = new byte[0];
            if (!"HEAD".equals(method)) {
                InputStream is = null;
                try {
                    is = (status >= 400) ? conn.getErrorStream() : conn.getInputStream();
                    if (is != null) {
                        body = readAllBytes(is);
                    }
                } finally {
                    if (is != null) {
                        is.close();
                    }
                }
            }

            HttpResult result = new HttpResult();
            result.statusCode = status;
            result.headers = headers;
            result.body = body;
            result.contentType = getHeaderIgnoreCase(headers, "Content-Type");
            result.contentLength = getHeaderIgnoreCase(headers, "Content-Length");
            return result;
        } finally {
            conn.disconnect();
        }
    }

    private static byte[] readAllBytes(InputStream is) throws Exception {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        byte[] buffer = new byte[8192];
        while (true) {
            int read = is.read(buffer);
            if (read < 0) {
                break;
            }
            baos.write(buffer, 0, read);
        }
        return baos.toByteArray();
    }

    private static ExtractionResult extractLinksAndAnchors(String page, String baseUrl) {
        ExtractionResult result = new ExtractionResult();
        if (page == null || page.isEmpty()) {
            return result;
        }

        Matcher fullAnchorMatcher = A_TAG_PATTERN.matcher(page);
        while (fullAnchorMatcher.find()) {
            String attrs = fullAnchorMatcher.group(1);
            String innerText = fullAnchorMatcher.group(2);
            String href = extractHref(attrs);
            String normalized = normalizeUrl(href, baseUrl);
            if (normalized != null) {
                result.normalizedLinks.add(normalized);
                String anchorText = normalizeAnchorText(innerText);
                if (!anchorText.isEmpty()) {
                    result.anchorTextsByTarget
                            .computeIfAbsent(normalized, k -> new ArrayList<>())
                            .add(anchorText);
                }
            }
        }

        Matcher openTagMatcher = ANY_OPEN_A_TAG_PATTERN.matcher(page);
        while (openTagMatcher.find()) {
            String attrs = openTagMatcher.group(1);
            String href = extractHref(attrs);
            String normalized = normalizeUrl(href, baseUrl);
            if (normalized != null) {
                result.normalizedLinks.add(normalized);
            }
        }
        return result;
    }

    private static void writeAnchorTexts(KVSClient kvs,
                                         Map<String, List<String>> anchorTextsByTarget,
                                         String sourceUrl) throws Exception {
        if (anchorTextsByTarget == null || anchorTextsByTarget.isEmpty()) {
            return;
        }

        String sourceHash = Hasher.hash(sourceUrl);
        String anchorCol = "anchor:" + sourceHash;

        for (Map.Entry<String, List<String>> entry : anchorTextsByTarget.entrySet()) {
            String targetUrl = entry.getKey();
            List<String> texts = entry.getValue();
            if (targetUrl == null || texts == null || texts.isEmpty()) {
                continue;
            }

            String mergedText = String.join(" ", texts).trim();
            if (mergedText.isEmpty()) {
                continue;
            }

            String targetKey = Hasher.hash(targetUrl);
            Row crawlRow = kvs.getRow(CRAWL_TABLE, targetKey);
            if (crawlRow != null && crawlRow.get(ATTEMPTED_COL) != null) {
                String old = crawlRow.get(anchorCol);
                crawlRow.put(anchorCol, joinAnchorText(old, mergedText));
                kvs.putRow(CRAWL_TABLE, crawlRow);
            } else {
                Row pending = kvs.getRow(PENDING_ANCHOR_TABLE, targetKey);
                if (pending == null) {
                    pending = new Row(targetKey);
                }
                String old = pending.get(anchorCol);
                pending.put(anchorCol, joinAnchorText(old, mergedText));
                kvs.putRow(PENDING_ANCHOR_TABLE, pending);
            }
        }
    }

    private static void mergePendingAnchorsIntoCrawlRow(KVSClient kvs, String targetKey, Row crawlRow) throws Exception {
        Row pending = kvs.getRow(PENDING_ANCHOR_TABLE, targetKey);
        if (pending == null) {
            return;
        }
        for (String col : pending.columns()) {
            if (col != null && col.startsWith("anchor")) {
                String existing = crawlRow.get(col);
                String incoming = pending.get(col);
                crawlRow.put(col, joinAnchorText(existing, incoming));
            }
        }
    }

    private static String joinAnchorText(String oldText, String newText) {
        boolean oldBlank = (oldText == null || oldText.isBlank());
        boolean newBlank = (newText == null || newText.isBlank());
        if (oldBlank) {
            return newBlank ? "" : newText.trim();
        }
        if (newBlank) {
            return oldText.trim();
        }
        return oldText.trim() + " " + newText.trim();
    }

    private static String extractHref(String attrs) {
        if (attrs == null) {
            return null;
        }
        Matcher m = HREF_ATTR_PATTERN.matcher(attrs);
        if (!m.find()) {
            return null;
        }
        if (m.group(2) != null) {
            return m.group(2);
        }
        if (m.group(3) != null) {
            return m.group(3);
        }
        return m.group(4);
    }

    private static String normalizeAnchorText(String raw) {
        if (raw == null) {
            return "";
        }
        return raw.replaceAll("(?is)<[^>]*>", " ")
                .replaceAll("\\s+", " ")
                .trim();
    }

    private static String normalizeSeedUrl(String seed) {
        return normalizeUrl(seed, null);
    }

    private static String normalizeUrl(String rawUrl, String baseUrl) {
        if (rawUrl == null) {
            return null;
        }
        String url = rawUrl.trim();
        if (url.isEmpty()) {
            return null;
        }

        if (url.startsWith("#")) {
            return (baseUrl != null) ? stripFragment(baseUrl) : null;
        }

        url = stripFragment(url);
        if (url.isEmpty()) {
            return (baseUrl != null) ? stripFragment(baseUrl) : null;
        }

        boolean isSchemeRelative = url.startsWith("//");
        if (isSchemeRelative) {
            if (baseUrl == null) {
                return null;
            }
            ParsedUrl base = parseNormalizedUrl(baseUrl);
            if (base == null) {
                return null;
            }
            url = base.protocol + ":" + url;
        }

        String[] parts = URLParser.parseURL(url);
        String protocol = parts[0];
        String host = parts[1];
        String port = parts[2];
        String path = parts[3];

        if (port != null && parseExplicitPortValue(port) == null) {
            return null;
        }

        if (protocol == null) {
            if (baseUrl == null) {
                return null;
            }
            ParsedUrl base = parseNormalizedUrl(baseUrl);
            if (base == null) {
                return null;
            }

            if (url.startsWith("/")) {
                protocol = base.protocol;
                host = base.host;
                port = Integer.toString(base.port);
                path = url;
            } else {
                protocol = base.protocol;
                host = base.host;
                port = Integer.toString(base.port);
                path = resolveRelativePath(base.path, url);
            }
        } else {
            protocol = protocol.toLowerCase(Locale.ROOT);
            if (!protocol.equals("http") && !protocol.equals("https")) {
                return null;
            }
            if (isSchemeRelative && (host == null || host.isEmpty())) {
                return null;
            }
            if (host == null || host.isEmpty()) {
                if (baseUrl == null) {
                    return null;
                }
                ParsedUrl base = parseNormalizedUrl(baseUrl);
                if (base == null) {
                    return null;
                }
                host = base.host;
                if (port == null || port.isEmpty()) {
                    port = Integer.toString(base.port);
                }
            }
            if (path == null || path.isEmpty()) {
                path = "/";
            }
        }

        if (port == null || port.isEmpty()) {
            port = protocol.equals("https") ? "443" : "80";
        }
        if (path == null || path.isEmpty()) {
            path = "/";
        }

        path = normalizePath(path);

        String normalized = protocol + "://" + host + ":" + port + path;
        if (shouldFilterNormalizedUrl(normalized)) {
            return null;
        }
        return normalized;
    }

    private static String stripFragment(String url) {
        int hashIndex = url.indexOf('#');
        return (hashIndex >= 0) ? url.substring(0, hashIndex) : url;
    }

    private static String resolveRelativePath(String basePath, String relative) {
        String baseDir = basePath;
        int lastSlash = baseDir.lastIndexOf('/');
        if (lastSlash >= 0) {
            baseDir = baseDir.substring(0, lastSlash + 1);
        } else {
            baseDir = "/";
        }
        return normalizePath(baseDir + relative);
    }

    // FIX #1: Preserve trailing slash — /subdir/ must NOT become /subdir
    private static String normalizePath(String path) {
        if (path == null || path.isEmpty()) {
            return "/";
        }
        String raw = path.startsWith("/") ? path : "/" + path;
        String[] pieces = raw.split("/", -1);
        List<String> stack = new ArrayList<>();
        for (String piece : pieces) {
            if (piece.isEmpty() || piece.equals(".")) {
                continue;
            }
            if (piece.equals("..")) {
                if (!stack.isEmpty()) {
                    stack.remove(stack.size() - 1);
                }
            } else {
                stack.add(piece);
            }
        }
        String result = "/" + String.join("/", stack);
        if (path.endsWith("/") && !result.endsWith("/")) {
            result += "/";
        }
        return result;
    }

    private static boolean shouldFilterNormalizedUrl(String normalizedUrl) {
        ParsedUrl parsed = parseNormalizedUrl(normalizedUrl);
        if (parsed == null) {
            return true;
        }
        if (!parsed.protocol.equals("http") && !parsed.protocol.equals("https")) {
            return true;
        }
        String lowerPath = parsed.path.toLowerCase(Locale.ROOT);
        for (String suffix : FILTERED_SUFFIXES) {
            if (lowerPath.endsWith(suffix)) {
                return true;
            }
        }
        return false;
    }

    private static ParsedUrl parseNormalizedUrl(String normalizedUrl) {
        if (normalizedUrl == null) {
            return null;
        }
        String[] parts = URLParser.parseURL(normalizedUrl);
        if (parts[0] == null || parts[1] == null) {
            return null;
        }

        ParsedUrl parsed = new ParsedUrl();
        parsed.protocol = parts[0].toLowerCase(Locale.ROOT);
        parsed.host = parts[1];
        Integer parsedPort = parseExplicitPortValue(parts[2]);
        if (parts[2] != null && parsedPort == null) {
            return null;
        }
        parsed.port = (parsedPort != null)
                ? parsedPort
                : (parsed.protocol.equals("https") ? 443 : 80);
        parsed.path = (parts[3] != null && !parts[3].isEmpty()) ? parts[3] : "/";
        return parsed;
    }

    private static Integer parseExplicitPortValue(String port) {
        if (port == null || port.isEmpty()) {
            return null;
        }
        for (int i = 0; i < port.length(); i++) {
            if (!Character.isDigit(port.charAt(i))) {
                return null;
            }
        }
        try {
            int value = Integer.parseInt(port);
            if (value < 1 || value > 65535) {
                return null;
            }
            return value;
        } catch (NumberFormatException nfe) {
            return null;
        }
    }

    private static String buildHostKey(ParsedUrl parsed) {
        return parsed.protocol + "://" + parsed.host + ":" + parsed.port;
    }

    private static boolean isHtml(String contentType) {
        return contentType != null && contentType.toLowerCase(Locale.ROOT).startsWith("text/html");
    }

    private static String getHeaderIgnoreCase(Map<String, String> headers, String headerName) {
        if (headers == null || headerName == null) {
            return null;
        }
        for (Map.Entry<String, String> entry : headers.entrySet()) {
            if (entry.getKey() != null && entry.getKey().equalsIgnoreCase(headerName)) {
                return entry.getValue();
            }
        }
        return null;
    }

    private static boolean matchesBlacklist(String normalizedUrl, List<String> patterns) {
        if (normalizedUrl == null || patterns == null || patterns.isEmpty()) {
            return false;
        }
        for (String pattern : patterns) {
            if (wildcardMatch(normalizedUrl, pattern)) {
                return true;
            }
        }
        return false;
    }

    private static boolean wildcardMatch(String text, String pattern) {
        if (text == null || pattern == null) {
            return false;
        }
        String regex = wildcardToRegex(pattern);
        return Pattern.compile(regex, Pattern.DOTALL).matcher(text).matches();
    }

    private static String wildcardToRegex(String pattern) {
        StringBuilder sb = new StringBuilder();
        sb.append("^");
        for (int i = 0; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            if (c == '*') {
                sb.append(".*");
            } else if ("\\.^$|?+()[]{}".indexOf(c) >= 0) {
                sb.append('\\').append(c);
            } else {
                sb.append(c);
            }
        }
        sb.append("$");
        return sb.toString();
    }

    private static RobotsInfo parseRobots(String robotsText) {
        RobotsInfo info = new RobotsInfo();
        if (robotsText == null) {
            return info;
        }

        List<String> currentAgents = new ArrayList<>();
        List<RobotsRule> currentRules = new ArrayList<>();

        String[] lines = robotsText.split("\\r?\\n");
        for (String rawLine : lines) {
            String line = stripRobotsComment(rawLine).trim();
            if (line.isEmpty()) {
                continue;
            }

            int colon = line.indexOf(':');
            if (colon < 0) {
                continue;
            }

            String key = line.substring(0, colon).trim().toLowerCase(Locale.ROOT);
            String value = line.substring(colon + 1).trim();

            if (key.equals("user-agent")) {
                if (!currentRules.isEmpty()) {
                    commitRobotsGroup(info, currentAgents, currentRules);
                    currentAgents = new ArrayList<>();
                    currentRules = new ArrayList<>();
                }
                currentAgents.add(value.toLowerCase(Locale.ROOT));
            } else if (key.equals("allow")) {
                // FIX #4: empty Allow: is a no-op, same as empty Disallow:
                if (!value.isEmpty()) {
                    currentRules.add(new RobotsRule(true, value));
                }
            } else if (key.equals("disallow")) {
                if (!value.isEmpty()) {
                    currentRules.add(new RobotsRule(false, value));
                }
            } else if (key.equals("crawl-delay")) {
                try {
                    Double delay = Double.parseDouble(value);
                    if (currentAgents.contains(USER_AGENT.toLowerCase(Locale.ROOT))) {
                        info.crawlDelaySeconds = delay;
                    } else if (currentAgents.contains("*") && info.crawlDelaySeconds == null) {
                        info.crawlDelaySeconds = delay;
                    }
                } catch (NumberFormatException ignored) {
                }
            }
        }

        commitRobotsGroup(info, currentAgents, currentRules);
        return info;
    }

    private static String stripRobotsComment(String line) {
        if (line == null) {
            return "";
        }
        int idx = line.indexOf('#');
        return (idx >= 0) ? line.substring(0, idx) : line;
    }

    private static void commitRobotsGroup(RobotsInfo info, List<String> agents, List<RobotsRule> rules) {
        if (agents == null || agents.isEmpty()) {
            return;
        }
        for (String agent : agents) {
            if (agent.equals(USER_AGENT.toLowerCase(Locale.ROOT))) {
                info.hasCrawlerSection = true;  // FIX #3: track that a section exists
                info.rulesForCrawler.addAll(rules);
            } else if (agent.equals("*")) {
                info.rulesForWildcard.addAll(rules);
            }
        }
    }

    private static String hashBytesSHA1(byte[] data) throws Exception {
        MessageDigest md = MessageDigest.getInstance("SHA-1");
        byte[] digest = md.digest(data);
        StringBuilder sb = new StringBuilder();
        for (byte b : digest) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }

    private static class ParsedUrl implements Serializable {
        String protocol;
        String host;
        int port;
        String path;
    }

    private static class HostState implements Serializable {
        String robotsBody;
        Double crawlDelaySeconds;
        Long lastRequestTimeMillis;
        String lastRequestUrl;
    }

    private static class RobotsRule implements Serializable {
        final boolean allow;
        final String prefix;

        RobotsRule(boolean allow, String prefix) {
            this.allow = allow;
            this.prefix = (prefix != null) ? prefix : "";
        }
    }

    private static class RobotsInfo implements Serializable {
        final List<RobotsRule> rulesForCrawler = new ArrayList<>();
        final List<RobotsRule> rulesForWildcard = new ArrayList<>();
        boolean hasCrawlerSection = false;  // FIX #3: true when any User-agent section matches our crawler
        Double crawlDelaySeconds;
    }

    private static class HttpResult implements Serializable {
        int statusCode;
        Map<String, String> headers = new HashMap<>();
        byte[] body = new byte[0];
        String contentType;
        String contentLength;
    }

    private static class FrontierBatch implements Serializable {
        final FlameRDD urls;
        final int beforeDedupCount;
        final int afterDedupCount;

        FrontierBatch(FlameRDD urls, int beforeDedupCount, int afterDedupCount) {
            this.urls = urls;
            this.beforeDedupCount = beforeDedupCount;
            this.afterDedupCount = afterDedupCount;
        }
    }

    private static class ExtractionResult implements Serializable {
        final LinkedHashSet<String> normalizedLinks = new LinkedHashSet<>();
        final Map<String, List<String>> anchorTextsByTarget = new LinkedHashMap<>();
    }
}
