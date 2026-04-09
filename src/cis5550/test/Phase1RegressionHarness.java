package cis5550.test;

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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

public class Phase1RegressionHarness {

  private static final String CRAWL_TABLE = "pt-crawl";
  private static final String HOST_TABLE = "pt-hosts";
  private static final String FETCH_ERROR_TABLE = "pt-fetch-errors";
  private static final String FETCH_ERROR_STAGE = "robots-fetch";
  private static final long DELAY_SLEEP_LOWER_BOUND_MILLIS = 150L;
  private static final long DELAY_SLEEP_UPPER_BOUND_MILLIS = 800L;
  private static final long DELAY_WAIT_SLACK_MILLIS = 150L;

  private final Path projectRoot;
  private final Method processUrlMethod;
  private final Method normalizeUrlMethod;
  private final List<HttpServer> servers;

  private Path runtimeDir;
  private Process kvsCoordinatorProcess;
  private Process kvsWorkerProcess;
  private KVSClient kvs;
  private String kvsCoordinatorAddress;

  private Phase1RegressionHarness(Path projectRoot) throws Exception {
    this.projectRoot = projectRoot.toAbsolutePath().normalize();
    this.processUrlMethod = Crawler.class.getDeclaredMethod(
            "processUrl", String.class, String.class, List.class, int.class);
    this.processUrlMethod.setAccessible(true);
    this.normalizeUrlMethod = Crawler.class.getDeclaredMethod(
            "normalizeUrl", String.class, String.class);
    this.normalizeUrlMethod.setAccessible(true);
    this.servers = new ArrayList<>();
  }

  public static void main(String[] args) throws Exception {
    Path root = (args.length >= 1)
            ? Path.of(args[0]).toAbsolutePath().normalize()
            : Path.of(".").toAbsolutePath().normalize();
    Phase1RegressionHarness harness = new Phase1RegressionHarness(root);
    harness.run();
  }

  private void run() throws Exception {
    System.out.println("Phase 1 regression harness starting");
    runtimeDir = Files.createTempDirectory("phase1-regression-");
    try {
      startKvs();
      runTest("HEAD-first behavior", this::testHeadFirstBehavior);
      runTest("Robots decision freeze", this::testRobotsDecisionFreeze);
      runTest("Redirect handling", this::testRedirectHandling);
      runTest("Crawl-delay timing", this::testCrawlDelayTiming);
      runTest("Durable fetch diagnostics", this::testDurableFetchDiagnostics);
      runTest("Normalization edge cases", this::testNormalizationEdgeCases);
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

    String javaBinary = projectRoot.resolve(Path.of("..", "..")).normalize().toFile().exists()
            ? Path.of(System.getProperty("java.home"), "bin", "java").toString()
            : "java";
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

  private void testHeadFirstBehavior() throws Exception {
    RecordedServer server = startServer(createHeadFirstHandler());
    String rootUrl = urlFor(server.port, "/");
    String childUrl = urlFor(server.port, "/child");

    List<String> frontier = processUrl(rootUrl);

    assertEquals(List.of(childUrl), frontier, "root frontier should contain child");
    List<String> sequence = server.snapshot();
    assertEquals(List.of("GET /robots.txt", "HEAD /", "GET /"), sequence,
            "expected robots fetch before HEAD/GET for the page");

    Row crawlRow = kvs.getRow(CRAWL_TABLE, Hasher.hash(rootUrl));
    assertNotNull(crawlRow, "root crawl row should exist");
    assertEquals("200", crawlRow.get("responseCode"), "root responseCode should be 200");
    assertEquals("text/html", crawlRow.get("contentType"), "root contentType should be text/html");
  }

  private void testRobotsDecisionFreeze() throws Exception {
    RecordedServer server = startServer(createRobotsDecisionHandler());
    String blockedUrl = urlFor(server.port, "/blocked/open/page.html");

    List<String> frontier = processUrl(blockedUrl);

    assertEquals(Collections.emptyList(), frontier, "blocked URL should produce no frontier");
    assertEquals(List.of("GET /robots.txt"), server.snapshot(),
            "robots-blocked URL should not issue HEAD/GET page requests");
    Row blockedRow = kvs.getRow(CRAWL_TABLE, Hasher.hash(blockedUrl));
    assertTrue(blockedRow == null, "blocked URL should not create a crawl row");
  }

  private void testRedirectHandling() throws Exception {
    RecordedServer server = startServer(createRedirectHandler());
    String redirectUrl = urlFor(server.port, "/redirect-source");
    String targetUrl = urlFor(server.port, "/target");

    List<String> frontier = processUrl(redirectUrl);

    assertEquals(List.of(targetUrl), frontier, "redirect frontier should contain normalized target");
    assertEquals(List.of("GET /robots.txt", "HEAD /redirect-source"), server.snapshot(),
            "redirect source should not receive a GET request");

    Row crawlRow = kvs.getRow(CRAWL_TABLE, Hasher.hash(redirectUrl));
    assertNotNull(crawlRow, "redirect row should exist");
    assertEquals("302", crawlRow.get("responseCode"), "redirect responseCode should be 302");
  }

  private void testCrawlDelayTiming() throws Exception {
    RecordedServer server = startServer(createDelayHandler());
    String rootUrl = urlFor(server.port, "/");
    String nextUrl = urlFor(server.port, "/next");

    List<String> firstFrontier = processUrl(rootUrl);
    assertEquals(List.of(nextUrl), firstFrontier, "delay fixture root should discover /next");

    String hostKey = hostKeyFor(server.port);
    Row initialHost = kvs.getRow(HOST_TABLE, hostKey);
    assertNotNull(initialHost, "delay fixture host row should exist");
    long nextAllowedAt = Long.parseLong(initialHost.get("nextAllowedAt"));
    long lastRequestTime = Long.parseLong(initialHost.get("lastRequestTime"));
    assertTrue(nextAllowedAt > lastRequestTime, "nextAllowedAt should be after lastRequestTime");

    int nextRequestsBefore = server.countPath("/next");
    long delayedStart = System.currentTimeMillis();
    List<String> delayedFrontier = processUrl(nextUrl);
    long delayedElapsed = System.currentTimeMillis() - delayedStart;

    assertEquals(List.of(nextUrl), delayedFrontier, "delayed call should requeue /next");
    assertTrue(delayedElapsed >= DELAY_SLEEP_LOWER_BOUND_MILLIS,
            "delayed call should pause before requeue; elapsed=" + delayedElapsed);
    assertTrue(delayedElapsed < DELAY_SLEEP_UPPER_BOUND_MILLIS,
            "delayed call should stay bounded; elapsed=" + delayedElapsed);
    assertEquals(nextRequestsBefore, server.countPath("/next"),
            "delayed call should not request /next early");
    assertTrue(kvs.getRow(CRAWL_TABLE, Hasher.hash(nextUrl)) == null,
            "/next should not be crawled during the delay window");

    long waitMillis = Math.max(0L, nextAllowedAt - System.currentTimeMillis()) + DELAY_WAIT_SLACK_MILLIS;
    Thread.sleep(waitMillis);

    List<String> finalFrontier = processUrl(nextUrl);
    assertEquals(Collections.emptyList(), finalFrontier, "/next should produce no new links");
    Row nextRow = kvs.getRow(CRAWL_TABLE, Hasher.hash(nextUrl));
    assertNotNull(nextRow, "/next crawl row should exist after waiting");
    assertEquals("200", nextRow.get("responseCode"), "/next responseCode should be 200");
    assertTrue(server.countPath("/next") >= 2, "/next should receive HEAD and GET after delay");
  }

  private void testDurableFetchDiagnostics() throws Exception {
    int unusedPort = reserveFreePort();
    String targetUrl = "http://127.0.0.1:" + unusedPort + "/";
    String robotsUrl = "http://127.0.0.1:" + unusedPort + "/robots.txt";
    int before = countRows(FETCH_ERROR_TABLE);

    List<String> frontier = processUrl(targetUrl);

    assertEquals(Collections.emptyList(), frontier, "failed fetch should produce no frontier");
    int after = countRows(FETCH_ERROR_TABLE);
    assertTrue(after == before + 1, "fetch error table should grow by one row");

    Row errorRow = findFetchErrorRow(robotsUrl, FETCH_ERROR_STAGE);
    assertNotNull(errorRow, "expected durable robots-fetch diagnostics row");
    assertEquals("GET", errorRow.get("method"), "robots diagnostics should record GET");
    assertEquals(FETCH_ERROR_STAGE, errorRow.get("stage"), "robots diagnostics should record stage");
    assertTrue(errorRow.get("exceptionClass") != null && !errorRow.get("exceptionClass").isEmpty(),
            "robots diagnostics should record exceptionClass");

    Row hostRow = kvs.getRow(HOST_TABLE, hostKeyFor(unusedPort));
    assertNotNull(hostRow, "failed robots fetch should create a host row");
    assertEquals("1", hostRow.get("robotsFetchError"), "host row should record robotsFetchError=1");
    assertEquals(FETCH_ERROR_STAGE, hostRow.get("lastFetchErrorStage"),
            "host row should record robots-fetch stage");
  }

  private void testNormalizationEdgeCases() throws Exception {
    int schemePort = reserveFreePort();
    RecordedServer server = startServer(createNormalizationHandler(schemePort));
    String baseUrl = urlFor(server.port, "/");
    String expectedSchemeRelative = "http://127.0.0.1:" + schemePort + "/scheme";
    String expectedRelativeFromRoot = urlFor(server.port, "/relative/page.html");
    String expectedRelativeFromDir = urlFor(server.port, "/dir/relative/page.html");
    String expectedAbsolute = urlFor(server.port, "/absolute");

    List<String> frontier = processUrl(baseUrl);
    Set<String> normalized = new LinkedHashSet<>(frontier);

    assertEquals(Set.of(expectedSchemeRelative, expectedRelativeFromRoot, expectedAbsolute), normalized,
            "normalization frontier should include scheme-relative, relative, and absolute URLs only");
    assertEquals(expectedSchemeRelative, normalizeUrl("//127.0.0.1:" + schemePort + "/scheme", baseUrl),
            "scheme-relative normalization should inherit the base protocol");
    assertEquals(expectedRelativeFromDir, normalizeUrl("relative/page.html", urlFor(server.port, "/dir/index.html")),
            "relative normalization should stay unchanged");
    assertEquals(expectedAbsolute, normalizeUrl(expectedAbsolute, baseUrl),
            "absolute normalization should stay unchanged");
    assertTrue(normalizeUrl("http://127.0.0.1:bad/invalid", baseUrl) == null,
            "invalid explicit port should normalize to null");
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

  private HttpHandler createHeadFirstHandler() {
    return exchange -> {
      RecordedExchange recorded = (RecordedExchange) exchange;
      recorded.record();
      String path = recorded.exchange.getRequestURI().getPath();
      if ("/".equals(path)) {
        respondText(recorded.exchange, 200, "text/html",
                "<html><body><a href=\"/child\">child</a></body></html>");
      } else if ("/robots.txt".equals(path)) {
        respondText(recorded.exchange, 404, "text/plain", "");
      } else if ("/child".equals(path)) {
        respondText(recorded.exchange, 200, "text/html", "<html><body>child</body></html>");
      } else {
        respondText(recorded.exchange, 404, "text/plain", "");
      }
    };
  }

  private HttpHandler createRobotsDecisionHandler() {
    return exchange -> {
      RecordedExchange recorded = (RecordedExchange) exchange;
      recorded.record();
      String path = recorded.exchange.getRequestURI().getPath();
      if ("/robots.txt".equals(path)) {
        respondText(recorded.exchange, 200, "text/plain",
                "User-agent: cis5550-crawler\nDisallow: /blocked\nAllow: /blocked/open\n");
      } else if ("/blocked/open/page.html".equals(path)) {
        respondText(recorded.exchange, 200, "text/html", "<html><body>blocked</body></html>");
      } else {
        respondText(recorded.exchange, 404, "text/plain", "");
      }
    };
  }

  private HttpHandler createRedirectHandler() {
    return exchange -> {
      RecordedExchange recorded = (RecordedExchange) exchange;
      recorded.record();
      String path = recorded.exchange.getRequestURI().getPath();
      if ("/robots.txt".equals(path)) {
        respondText(recorded.exchange, 404, "text/plain", "");
      } else if ("/redirect-source".equals(path) && "HEAD".equals(recorded.exchange.getRequestMethod())) {
        Headers headers = recorded.exchange.getResponseHeaders();
        headers.set("Location", "/target");
        headers.set("Content-Length", "0");
        recorded.exchange.sendResponseHeaders(302, -1);
        recorded.exchange.close();
      } else if ("/redirect-source".equals(path)) {
        respondText(recorded.exchange, 200, "text/html", "<html><body>unexpected</body></html>");
      } else if ("/target".equals(path)) {
        respondText(recorded.exchange, 200, "text/html", "<html><body>target</body></html>");
      } else {
        respondText(recorded.exchange, 404, "text/plain", "");
      }
    };
  }

  private HttpHandler createDelayHandler() {
    return exchange -> {
      RecordedExchange recorded = (RecordedExchange) exchange;
      recorded.record();
      String path = recorded.exchange.getRequestURI().getPath();
      if ("/robots.txt".equals(path)) {
        respondText(recorded.exchange, 200, "text/plain",
                "User-agent: cis5550-crawler\nCrawl-delay: 1\n");
      } else if ("/".equals(path)) {
        respondText(recorded.exchange, 200, "text/html",
                "<html><body><a href=\"/next\">next</a></body></html>");
      } else if ("/next".equals(path)) {
        respondText(recorded.exchange, 200, "text/html", "<html><body>done</body></html>");
      } else {
        respondText(recorded.exchange, 404, "text/plain", "");
      }
    };
  }

  private HttpHandler createNormalizationHandler(int schemePort) {
    return exchange -> {
      RecordedExchange recorded = (RecordedExchange) exchange;
      recorded.record();
      String path = recorded.exchange.getRequestURI().getPath();
      if ("/robots.txt".equals(path)) {
        respondText(recorded.exchange, 404, "text/plain", "");
      } else if ("/".equals(path)) {
        String page = "<html><body>"
                + "<a href=\"//127.0.0.1:" + schemePort + "/scheme\">scheme</a>"
                + "<a href=\"relative/page.html\">relative</a>"
                + "<a href=\"" + urlFor(recorded.port(), "/absolute") + "\">absolute</a>"
                + "<a href=\"http://127.0.0.1:bad/invalid\">invalid</a>"
                + "</body></html>";
        respondText(recorded.exchange, 200, "text/html", page);
      } else if ("/absolute".equals(path) || "/dir/relative/page.html".equals(path)) {
        respondText(recorded.exchange, 200, "text/html", "<html><body>ok</body></html>");
      } else {
        respondText(recorded.exchange, 404, "text/plain", "");
      }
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

  private String normalizeUrl(String rawUrl, String baseUrl) throws Exception {
    return (String) normalizeUrlMethod.invoke(null, rawUrl, baseUrl);
  }

  private int countRows(String table) throws Exception {
    int count = 0;
    try {
      var iter = kvs.scan(table);
      while (iter.hasNext()) {
        iter.next();
        count++;
      }
    } catch (Exception e) {
      return 0;
    }
    return count;
  }

  private Row findFetchErrorRow(String requestUrl, String stage) throws Exception {
    var iter = kvs.scan(FETCH_ERROR_TABLE);
    while (iter.hasNext()) {
      Row row = iter.next();
      if (Objects.equals(requestUrl, row.get("requestUrl")) && Objects.equals(stage, row.get("stage"))) {
        return row;
      }
    }
    return null;
  }

  private static String urlFor(int port, String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private static String hostKeyFor(int port) {
    return "http://127.0.0.1:" + port;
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

  private static class RecordedRequest {
    final long timestampMillis;
    final String method;
    final String path;

    RecordedRequest(String method, String path) {
      this.timestampMillis = System.currentTimeMillis();
      this.method = method;
      this.path = path;
    }
  }

  private static class RecordedServer {
    final int port;
    final List<RecordedRequest> requests;
    HttpServer server;

    RecordedServer(int port) {
      this.port = port;
      this.requests = Collections.synchronizedList(new ArrayList<>());
    }

    List<String> snapshot() {
      synchronized (requests) {
        List<String> out = new ArrayList<>();
        for (RecordedRequest request : requests) {
          out.add(request.method + " " + request.path);
        }
        return out;
      }
    }

    int countPath(String path) {
      synchronized (requests) {
        int count = 0;
        for (RecordedRequest request : requests) {
          if (request.path.equals(path)) {
            count++;
          }
        }
        return count;
      }
    }
  }

  private static class RecordedExchange extends HttpExchange {
    final HttpExchange exchange;
    final RecordedServer server;

    RecordedExchange(HttpExchange exchange, RecordedServer server) {
      this.exchange = exchange;
      this.server = server;
    }

    void record() {
      server.requests.add(new RecordedRequest(exchange.getRequestMethod(), exchange.getRequestURI().getPath()));
    }

    int port() {
      return server.port;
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
