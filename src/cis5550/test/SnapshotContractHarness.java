package cis5550.test;

import cis5550.jobs.CrawlSnapshotExporter;
import cis5550.jobs.Crawler;
import cis5550.kvs.KVSClient;
import cis5550.kvs.Row;
import cis5550.tools.Hasher;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.lang.reflect.Method;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

public class SnapshotContractHarness {

  private static final String CRAWL_TABLE = "pt-crawl";
  private static final String HOST_TABLE = "pt-hosts";
  private static final String MANIFEST_TABLE = "pt-snapshot-manifests-v1";
  private static final String DUPLICATE_ALIAS_TYPE = "duplicate-content";
  private static final String REDIRECT_ALIAS_TYPE = "redirect";
  private static final long HOST_DELAY_SLACK_MILLIS = 150L;

  private final Path projectRoot;
  private final Method processUrlMethod;
  private final List<HttpServer> servers;

  private Path runtimeDir;
  private Process kvsCoordinatorProcess;
  private Process kvsWorkerProcess;
  private KVSClient kvs;
  private String kvsCoordinatorAddress;

  private SnapshotContractHarness(Path projectRoot) throws Exception {
    this.projectRoot = projectRoot.toAbsolutePath().normalize();
    this.processUrlMethod = Crawler.class.getDeclaredMethod(
            "processUrl", String.class, String.class, List.class, int.class);
    this.processUrlMethod.setAccessible(true);
    this.servers = new ArrayList<>();
  }

  public static void main(String[] args) throws Exception {
    Path root = (args.length >= 1)
            ? Path.of(args[0]).toAbsolutePath().normalize()
            : Path.of(".").toAbsolutePath().normalize();
    SnapshotContractHarness harness = new SnapshotContractHarness(root);
    harness.run();
  }

  private void run() throws Exception {
    System.out.println("Snapshot contract harness starting");
    runtimeDir = Files.createTempDirectory("snapshot-contract-");
    try {
      startKvs();
      runTest("Snapshot export contract", this::testSnapshotExportContract);
      System.out.println("ALL TESTS PASSED");
    } finally {
      stopServers();
      stopProcess(kvsWorkerProcess);
      stopProcess(kvsCoordinatorProcess);
      if (runtimeDir != null) {
        deleteRecursively(runtimeDir);
      }
    }
  }

  private void startKvs() throws Exception {
    int coordinatorPort = reserveFreePort();
    int workerPort = reserveFreePort();
    kvsCoordinatorAddress = "localhost:" + coordinatorPort;

    String javaBinary = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    String kvsClasspath = projectRoot.resolve("lib/kvs.jar") + ":" + projectRoot.resolve("lib/webserver.jar");

    Path kvsLog = runtimeDir.resolve("kvs-coordinator.log");
    kvsCoordinatorProcess = new ProcessBuilder(
            javaBinary, "-cp", kvsClasspath, "cis5550.kvs.Coordinator", Integer.toString(coordinatorPort))
            .directory(projectRoot.toFile())
            .redirectErrorStream(true)
            .redirectOutput(kvsLog.toFile())
            .start();

    Path workerDir = runtimeDir.resolve("worker");
    Files.createDirectories(workerDir);
    Path workerLog = runtimeDir.resolve("kvs-worker.log");
    kvsWorkerProcess = new ProcessBuilder(
            javaBinary, "-cp", kvsClasspath, "cis5550.kvs.Worker",
            Integer.toString(workerPort), workerDir.toString(), kvsCoordinatorAddress)
            .directory(projectRoot.toFile())
            .redirectErrorStream(true)
            .redirectOutput(workerLog.toFile())
            .start();

    waitForWorkers("http://localhost:" + coordinatorPort + "/workers", "1");
    kvs = new KVSClient(kvsCoordinatorAddress);
  }

  private void runTest(String name, ThrowingRunnable test) throws Exception {
    System.out.println("RUN " + name);
    test.run();
    System.out.println("PASS " + name);
  }

  private void testSnapshotExportContract() throws Exception {
    RecordedServer server = startServer(createSnapshotFixtureHandler());
    String sourceUrl = urlFor(server.port, "/source");
    String canonicalUrl = urlFor(server.port, "/canonical");
    String duplicateUrl = urlFor(server.port, "/duplicate-content");
    String redirectSourceUrl = urlFor(server.port, "/redirect-source");
    String redirectTargetUrl = urlFor(server.port, "/redirect-target");

    Set<String> initialFrontier = new LinkedHashSet<>(processUrl(sourceUrl));
    assertEquals(Set.of(canonicalUrl, redirectSourceUrl, duplicateUrl), initialFrontier,
            "source page should emit canonical, redirect source, and duplicate URLs");

    crawlUrlWithDelaySupport(canonicalUrl);
    List<String> redirectFrontier = crawlUrlWithDelaySupport(redirectSourceUrl);
    assertEquals(List.of(redirectTargetUrl), redirectFrontier,
            "redirect source should emit redirect target");
    crawlUrlWithDelaySupport(redirectTargetUrl);
    crawlUrlWithDelaySupport(duplicateUrl);

    String snapshotId = CrawlSnapshotExporter.exportSnapshot(kvs);
    Row manifest = kvs.getRow(MANIFEST_TABLE, snapshotId);
    assertNotNull(manifest, "snapshot manifest should exist");
    assertEquals("crawl-snapshot-v1", manifest.get("schemaVersion"), "unexpected schemaVersion");
    assertEquals("complete", manifest.get("status"), "snapshot manifest should be complete");

    String docsTable = manifest.get("docsTable");
    String aliasesTable = manifest.get("urlAliasesTable");
    String anchorEdgesTable = manifest.get("anchorEdgesTable");

    assertEquals("3", manifest.get("docsCount"), "docsCount should be 3");
    assertEquals("2", manifest.get("aliasCount"), "aliasCount should be 2");
    assertEquals("3", manifest.get("anchorEdgeCount"), "anchorEdgeCount should be 3");
    assertEquals(3, countRows(docsTable), "docs table row count should match manifest");
    assertEquals(2, countRows(aliasesTable), "alias table row count should match manifest");
    assertEquals(3, countRows(anchorEdgesTable), "anchor edges row count should match manifest");

    Map<String, Row> docsByUrl = readRowsByField(docsTable, "url");
    Row sourceDoc = docsByUrl.get(sourceUrl);
    Row canonicalDoc = docsByUrl.get(canonicalUrl);
    Row redirectTargetDoc = docsByUrl.get(redirectTargetUrl);

    assertNotNull(sourceDoc, "source doc should be exported");
    assertNotNull(canonicalDoc, "canonical doc should be exported");
    assertNotNull(redirectTargetDoc, "redirect target doc should be exported");
    assertTrue(!docsByUrl.containsKey(duplicateUrl), "duplicate URL should not appear as a canonical doc");

    String canonicalDocId = canonicalDoc.get("docId");
    String redirectTargetDocId = redirectTargetDoc.get("docId");
    assertEquals(Hasher.hash(canonicalUrl), canonicalDocId, "canonical docId should hash canonical URL");
    assertEquals(canonicalUrl, canonicalDoc.get("canonicalURL"), "canonical doc should self-reference canonicalURL");
    assertTrue(canonicalDoc.get("contentHash") != null && !canonicalDoc.get("contentHash").isEmpty(),
            "canonical doc should include contentHash");
    assertTrue(canonicalDoc.get("fetchedAt") != null && !canonicalDoc.get("fetchedAt").isEmpty(),
            "canonical doc should include fetchedAt");
    assertTrue(canonicalDoc.getBytes("page") != null, "canonical doc should include page bytes");
    assertNoDynamicAnchorColumns(canonicalDoc);

    Row duplicateAlias = findAliasRow(aliasesTable, duplicateUrl, DUPLICATE_ALIAS_TYPE);
    Row redirectAlias = findAliasRow(aliasesTable, redirectSourceUrl, REDIRECT_ALIAS_TYPE);
    assertNotNull(duplicateAlias, "duplicate-content alias should be exported");
    assertNotNull(redirectAlias, "redirect alias should be exported");
    assertEquals(canonicalUrl, duplicateAlias.get("targetUrl"),
            "duplicate alias should resolve to canonical URL");
    assertEquals(canonicalDocId, duplicateAlias.get("targetDocId"),
            "duplicate alias should resolve to canonical docId");
    assertEquals(redirectTargetUrl, redirectAlias.get("targetUrl"),
            "redirect alias should resolve to redirect target URL");
    assertEquals(redirectTargetDocId, redirectAlias.get("targetDocId"),
            "redirect alias should resolve to redirect target docId when crawled");

    List<Row> anchorEdges = readRows(anchorEdgesTable);
    Set<String> exportedDocIds = Set.of(
            sourceDoc.get("docId"),
            canonicalDocId,
            redirectTargetDocId
    );
    assertEquals(3, anchorEdges.size(), "expected three resolved anchor edges");
    for (Row edge : anchorEdges) {
      assertTrue(exportedDocIds.contains(edge.get("targetDocId")),
              "anchor edge targetDocId should resolve to an exported doc");
      assertTrue(edge.get("anchorText") != null && !edge.get("anchorText").isEmpty(),
              "anchor edge should retain anchorText");
    }
    assertAnchorEdge(anchorEdges, sourceUrl, canonicalUrl, canonicalDocId, "Canonical Link");
    assertAnchorEdge(anchorEdges, sourceUrl, canonicalUrl, canonicalDocId, "Duplicate Link");
    assertAnchorEdge(anchorEdges, sourceUrl, redirectTargetUrl, redirectTargetDocId, "Redirect Link");
  }

  private void assertNoDynamicAnchorColumns(Row row) {
    for (String col : row.columns()) {
      assertTrue(col == null || !col.startsWith("anchor:"),
              "snapshot docs row should not expose dynamic anchor columns");
    }
  }

  private void assertAnchorEdge(List<Row> edges,
                                String sourceUrl,
                                String targetUrl,
                                String targetDocId,
                                String anchorText) {
    for (Row edge : edges) {
      if (Objects.equals(sourceUrl, edge.get("sourceUrl"))
              && Objects.equals(targetUrl, edge.get("targetUrl"))
              && Objects.equals(targetDocId, edge.get("targetDocId"))
              && Objects.equals(anchorText, edge.get("anchorText"))) {
        return;
      }
    }
    throw new RuntimeException("expected anchor edge source=" + sourceUrl
            + " target=" + targetUrl + " targetDocId=" + targetDocId + " anchorText=" + anchorText);
  }

  private Row findAliasRow(String table, String sourceUrl, String aliasType) throws Exception {
    for (Row row : readRows(table)) {
      if (Objects.equals(sourceUrl, row.get("sourceUrl"))
              && Objects.equals(aliasType, row.get("aliasType"))) {
        return row;
      }
    }
    return null;
  }

  private Map<String, Row> readRowsByField(String table, String field) throws Exception {
    Map<String, Row> rows = new LinkedHashMap<>();
    for (Row row : readRows(table)) {
      rows.put(row.get(field), row);
    }
    return rows;
  }

  private List<Row> readRows(String table) throws Exception {
    List<Row> rows = new ArrayList<>();
    var iter = kvs.scan(table);
    while (iter.hasNext()) {
      rows.add(iter.next());
    }
    return rows;
  }

  private int countRows(String table) throws Exception {
    int count = 0;
    var iter = kvs.scan(table);
    while (iter.hasNext()) {
      iter.next();
      count++;
    }
    return count;
  }

  private RecordedServer startServer(HttpHandler handler) throws IOException {
    int port = reserveFreePort();
    RecordedServer recorded = new RecordedServer(port);
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
    server.createContext("/", exchange -> handler.handle(new RecordedExchange(exchange, recorded)));
    server.start();
    recorded.server = server;
    servers.add(server);
    return recorded;
  }

  private HttpHandler createSnapshotFixtureHandler() {
    return exchange -> {
      RecordedExchange recorded = (RecordedExchange) exchange;
      String path = recorded.exchange.getRequestURI().getPath();

      if ("/robots.txt".equals(path)) {
        respondText(recorded.exchange, 404, "text/plain", "");
        return;
      }
      if ("/source".equals(path)) {
        String body = "<html><body>"
                + "<a href=\"/canonical\">Canonical Link</a>"
                + "<a href=\"/redirect-source\">Redirect Link</a>"
                + "<a href=\"/duplicate-content\">Duplicate Link</a>"
                + "</body></html>";
        respondText(recorded.exchange, 200, "text/html", body);
        return;
      }
      if ("/canonical".equals(path) || "/duplicate-content".equals(path)) {
        respondText(recorded.exchange, 200, "text/html", "<html><body>shared-body</body></html>");
        return;
      }
      if ("/redirect-source".equals(path) && "HEAD".equals(recorded.exchange.getRequestMethod())) {
        Headers headers = recorded.exchange.getResponseHeaders();
        headers.set("Location", "/redirect-target");
        headers.set("Content-Length", "0");
        recorded.exchange.sendResponseHeaders(302, -1);
        recorded.exchange.close();
        return;
      }
      if ("/redirect-source".equals(path)) {
        respondText(recorded.exchange, 200, "text/html", "<html><body>unexpected-get</body></html>");
        return;
      }
      if ("/redirect-target".equals(path)) {
        respondText(recorded.exchange, 200, "text/html", "<html><body>redirect-target</body></html>");
        return;
      }

      respondText(recorded.exchange, 404, "text/plain", "");
    };
  }

  private List<String> processUrl(String url) throws Exception {
    @SuppressWarnings("unchecked")
    Iterable<String> raw = (Iterable<String>) processUrlMethod.invoke(null, url, kvsCoordinatorAddress, Collections.emptyList(), 0);
    List<String> out = new ArrayList<>();
    for (String value : raw) {
      out.add(value);
    }
    return out;
  }

  private List<String> crawlUrlWithDelaySupport(String url) throws Exception {
    while (true) {
      List<String> frontier = processUrl(url);
      Row crawlRow = kvs.getRow(CRAWL_TABLE, Hasher.hash(url));
      if (!(frontier.size() == 1 && Objects.equals(url, frontier.get(0)) && crawlRow == null)) {
        return frontier;
      }
      sleepUntilHostReady(url);
    }
  }

  private void sleepUntilHostReady(String url) throws Exception {
    URL parsed = new URL(url);
    int port = parsed.getPort() >= 0 ? parsed.getPort() : parsed.getDefaultPort();
    String hostKey = parsed.getProtocol() + "://" + parsed.getHost() + ":" + port;
    Row hostRow = kvs.getRow(HOST_TABLE, hostKey);
    assertNotNull(hostRow, "expected host row for delayed URL " + url);
    String nextAllowedAt = hostRow.get("nextAllowedAt");
    assertNotNull(nextAllowedAt, "expected nextAllowedAt for delayed URL " + url);
    long waitMillis = Math.max(0L, Long.parseLong(nextAllowedAt) - System.currentTimeMillis()) + HOST_DELAY_SLACK_MILLIS;
    Thread.sleep(waitMillis);
  }

  private static String urlFor(int port, String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private static int reserveFreePort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    }
  }

  private static void waitForWorkers(String url, String expectedPrefix) throws Exception {
    long deadline = System.currentTimeMillis() + Duration.ofSeconds(10).toMillis();
    while (System.currentTimeMillis() < deadline) {
      try {
        String body = httpGet(url);
        if (body.startsWith(expectedPrefix)) {
          return;
        }
      } catch (IOException ignored) {
      }
      Thread.sleep(100);
    }
    throw new RuntimeException("Timed out waiting for workers at " + url);
  }

  private static String httpGet(String urlString) throws IOException {
    HttpURLConnection conn = (HttpURLConnection) new URL(urlString).openConnection();
    conn.setConnectTimeout(1000);
    conn.setReadTimeout(1000);
    conn.connect();
    try {
      return new String(conn.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    } finally {
      conn.disconnect();
    }
  }

  private static void respondText(HttpExchange exchange, int statusCode, String contentType, String body) throws IOException {
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    Headers headers = exchange.getResponseHeaders();
    headers.set("Content-Type", contentType);
    headers.set("Content-Length", Integer.toString(bytes.length));
    if ("HEAD".equals(exchange.getRequestMethod())) {
      exchange.sendResponseHeaders(statusCode, -1);
      exchange.close();
      return;
    }
    exchange.sendResponseHeaders(statusCode, bytes.length);
    try (OutputStream os = exchange.getResponseBody()) {
      os.write(bytes);
    }
  }

  private void stopServers() {
    for (HttpServer server : servers) {
      try {
        server.stop(0);
      } catch (Exception ignored) {
      }
    }
    servers.clear();
  }

  private static void stopProcess(Process process) {
    if (process == null) {
      return;
    }
    process.destroy();
    try {
      if (!process.waitFor(2, java.util.concurrent.TimeUnit.SECONDS)) {
        process.destroyForcibly();
        process.waitFor();
      }
    } catch (InterruptedException ie) {
      Thread.currentThread().interrupt();
    }
  }

  private static void deleteRecursively(Path path) throws IOException {
    if (!Files.exists(path)) {
      return;
    }
    List<Path> paths = new ArrayList<>();
    try (var stream = Files.walk(path)) {
      stream.forEach(paths::add);
    }
    Collections.reverse(paths);
    for (Path p : paths) {
      Files.deleteIfExists(p);
    }
  }

  private static void assertEquals(Object expected, Object actual, String message) {
    if (!Objects.equals(expected, actual)) {
      throw new RuntimeException(message + " expected=" + expected + " actual=" + actual);
    }
  }

  private static void assertNotNull(Object value, String message) {
    if (value == null) {
      throw new RuntimeException(message);
    }
  }

  private static void assertTrue(boolean condition, String message) {
    if (!condition) {
      throw new RuntimeException(message);
    }
  }

  @FunctionalInterface
  private interface ThrowingRunnable {
    void run() throws Exception;
  }

  private static final class RecordedServer {
    final int port;
    HttpServer server;

    RecordedServer(int port) {
      this.port = port;
    }
  }

  private static final class RecordedExchange extends HttpExchange {
    private final HttpExchange exchange;
    private final RecordedServer recordedServer;

    RecordedExchange(HttpExchange exchange, RecordedServer recordedServer) {
      this.exchange = exchange;
      this.recordedServer = recordedServer;
    }

    int port() {
      return recordedServer.port;
    }

    @Override
    public Headers getRequestHeaders() {
      return exchange.getRequestHeaders();
    }

    @Override
    public Headers getResponseHeaders() {
      return exchange.getResponseHeaders();
    }

    @Override
    public java.net.URI getRequestURI() {
      return exchange.getRequestURI();
    }

    @Override
    public String getRequestMethod() {
      return exchange.getRequestMethod();
    }

    @Override
    public com.sun.net.httpserver.HttpContext getHttpContext() {
      return exchange.getHttpContext();
    }

    @Override
    public void close() {
      exchange.close();
    }

    @Override
    public java.io.InputStream getRequestBody() {
      return exchange.getRequestBody();
    }

    @Override
    public OutputStream getResponseBody() {
      return exchange.getResponseBody();
    }

    @Override
    public void sendResponseHeaders(int rCode, long responseLength) throws IOException {
      exchange.sendResponseHeaders(rCode, responseLength);
    }

    @Override
    public java.net.InetSocketAddress getRemoteAddress() {
      return exchange.getRemoteAddress();
    }

    @Override
    public int getResponseCode() {
      return exchange.getResponseCode();
    }

    @Override
    public java.net.InetSocketAddress getLocalAddress() {
      return exchange.getLocalAddress();
    }

    @Override
    public String getProtocol() {
      return exchange.getProtocol();
    }

    @Override
    public Object getAttribute(String name) {
      return exchange.getAttribute(name);
    }

    @Override
    public void setAttribute(String name, Object value) {
      exchange.setAttribute(name, value);
    }

    @Override
    public void setStreams(java.io.InputStream i, OutputStream o) {
      exchange.setStreams(i, o);
    }

    @Override
    public com.sun.net.httpserver.HttpPrincipal getPrincipal() {
      return exchange.getPrincipal();
    }
  }
}
