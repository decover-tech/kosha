package com.decoverai.kosha;

import static org.junit.jupiter.api.Assertions.*;

import com.decoverai.kosha.generated.WireModels;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * Offline SDK contract fixture tests ({@code clients/conformance/sdk/*.json}) plus
 * transport, retry, filter, bulk, pagination, searchMany, and namespace unit tests.
 */
class SdkFixturesTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};
    private static final TypeReference<Map<String, String>> STRING_MAP_TYPE = new TypeReference<>() {};

    private static Path sdkFixturesDir() {
        return Path.of("..").resolve("conformance").resolve("sdk").normalize();
    }

    // ── Shared SDK contract fixtures ────────────────────────────────────────

    @Test
    void sharedDocumentFixtures() throws Exception {
        JsonNode root = MAPPER.readTree(Files.readString(sdkFixturesDir().resolve("documents.json")));

        for (JsonNode tc : root.get("encode")) {
            String name = tc.get("name").asText();
            Map<String, String> rawTypes = tc.has("types")
                    ? MAPPER.convertValue(tc.get("types"), STRING_MAP_TYPE)
                    : Map.of();
            boolean partial = tc.has("partial") && tc.get("partial").asBoolean();
            Map<String, Object> doc = MAPPER.convertValue(tc.get("document"), MAP_TYPE);

            Map<String, FieldType> types = Documents.normalizeTypes(rawTypes);
            WireModels.V1Document wire = Documents.encodeDocument(doc, types, partial);

            List<List<String>> got = new ArrayList<>();
            assertNotNull(wire.fields, "encode " + name + ": fields null");
            for (WireModels.V1Field f : wire.fields) {
                got.add(List.of(f.name, f.fieldType, f.value));
            }
            got.sort(Comparator.comparing(a -> a.get(0)));

            List<List<String>> want = new ArrayList<>();
            for (JsonNode arr : tc.get("fields")) {
                want.add(List.of(arr.get(0).asText(), arr.get(1).asText(), arr.get(2).asText()));
            }
            want.sort(Comparator.comparing(a -> a.get(0)));

            assertEquals(want, got, "encode fixture \"" + name + "\" mismatch");
        }

        for (JsonNode tc : root.get("encode_errors")) {
            String name = tc.get("name").asText();
            Map<String, String> rawTypes = tc.has("types")
                    ? MAPPER.convertValue(tc.get("types"), STRING_MAP_TYPE)
                    : Map.of();
            boolean partial = tc.has("partial") && tc.get("partial").asBoolean();
            Map<String, Object> doc = MAPPER.convertValue(tc.get("document"), MAP_TYPE);

            assertThrows(
                    KoshaConfigException.class,
                    () -> {
                        Map<String, FieldType> types = Documents.normalizeTypes(rawTypes);
                        Documents.encodeDocument(doc, types, partial);
                    },
                    "encode_error fixture \"" + name + "\" must throw KoshaConfigException");
        }

        for (JsonNode tc : root.get("decode")) {
            String name = tc.get("name").asText();
            String docId = tc.get("doc_id").asText();
            List<WireModels.V1Field> wireFields = new ArrayList<>();
            for (JsonNode arr : tc.get("fields")) {
                wireFields.add(new WireModels.V1Field()
                        .withName(arr.get(0).asText())
                        .withFieldType(arr.get(1).asText())
                        .withValue(arr.get(2).asText()));
            }
            Map<String, Object> decoded = Documents.decodeFields(docId, wireFields);
            JsonNode gotNode = MAPPER.readTree(MAPPER.writeValueAsBytes(decoded));
            assertEquals(tc.get("document"), gotNode, "decode fixture \"" + name + "\" mismatch");
        }
    }

    @Test
    void sharedResultFixtures() throws Exception {
        JsonNode root = MAPPER.readTree(Files.readString(sdkFixturesDir().resolve("results.json")));
        for (JsonNode tc : root.get("cases")) {
            String name = tc.get("name").asText();
            byte[] wireBytes = MAPPER.writeValueAsBytes(tc.get("wire"));
            SearchResult res = Documents.decodeSearch(wireBytes);
            JsonNode got = MAPPER.readTree(MAPPER.writeValueAsBytes(res));
            assertEquals(tc.get("result"), got, "result fixture \"" + name + "\" mismatch");
        }
    }

    @Test
    void javaTemporalAndNumericEdgeCases() {
        Map<String, Object> doc = new LinkedHashMap<>();
        doc.put("id", "t1");
        doc.put("inst", Instant.parse("2024-01-02T03:04:05Z"));
        doc.put("day", LocalDate.of(2024, 1, 2));
        doc.put("odt", OffsetDateTime.of(2024, 1, 2, 5, 4, 5, 0, ZoneOffset.ofHours(2)));
        doc.put("whole", 42.0);
        doc.put("negZero", -0.0);
        doc.put("vec", new double[] {0.5, 1.0, 0.25, 0.0, 0.0, 0.0, 0.0, 1.0});

        WireModels.V1Document wire = Documents.encodeDocument(doc, Map.of(), false);
        Map<String, WireModels.V1Field> byName = new HashMap<>();
        for (WireModels.V1Field f : wire.fields) {
            byName.put(f.name, f);
        }

        assertEquals("Date", byName.get("inst").fieldType);
        assertEquals("2024-01-02T03:04:05Z", byName.get("inst").value);
        assertEquals("Date", byName.get("day").fieldType);
        assertEquals("2024-01-02", byName.get("day").value);
        assertEquals("Date", byName.get("odt").fieldType);
        assertEquals("2024-01-02T05:04:05+02:00", byName.get("odt").value);
        assertEquals("Float", byName.get("whole").fieldType);
        assertEquals("42", byName.get("whole").value);
        assertEquals("0", byName.get("negZero").value);
        assertEquals("Vector", byName.get("vec").fieldType);
        assertEquals("[0.5,1,0.25,0,0,0,0,1]", byName.get("vec").value);

        // NaN, Infinity, non-integer id, and unsupported types are rejected.
        assertThrows(KoshaConfigException.class, () ->
                Documents.encodeDocument(Map.of("id", "x", "bad", Double.NaN), Map.of(), false));
        assertThrows(KoshaConfigException.class, () ->
                Documents.encodeDocument(Map.of("id", "x", "bad", Double.POSITIVE_INFINITY), Map.of(), false));
        assertThrows(KoshaConfigException.class, () ->
                Documents.encodeDocument(Map.of("id", "x", "bad", List.of(1.0, Double.NaN)), Map.of(), false));
        assertThrows(KoshaConfigException.class, () ->
                Documents.encodeDocument(Map.of("id", 1.5), Map.of(), false));
        assertThrows(KoshaConfigException.class, () ->
                Documents.encodeDocument(Map.of("id", "x", "obj", new Object()), Map.of(), false));
    }

    // ── Idempotency, config, filters, schema, searchBody ────────────────────

    @Test
    void idempotencyTableMatchesContract() {
        assertTrue(RetryPolicy.isIdempotent("GET", "/v1/namespaces"));
        assertTrue(RetryPolicy.isIdempotent("HEAD", "/v1/whoami"));
        assertTrue(RetryPolicy.isIdempotent("DELETE", "/v1/namespaces/demo"));
        assertFalse(RetryPolicy.isIdempotent("DELETE", "/v1/namespaces/demo/branch"));
        assertTrue(RetryPolicy.isIdempotent("POST", "/v1/namespaces/demo/search"));
        assertTrue(RetryPolicy.isIdempotent("POST", "/v1/namespaces/demo/exists"));
        assertTrue(RetryPolicy.isIdempotent("POST", "/v1/namespaces/demo/documents"));
        assertTrue(RetryPolicy.isIdempotent("POST", "/v1/namespaces/demo/replace"));
        assertTrue(RetryPolicy.isIdempotent("POST", "/v1/namespaces/demo/delete"));
        assertTrue(RetryPolicy.isIdempotent("POST", "/v1/namespaces/demo/flush"));
        assertFalse(RetryPolicy.isIdempotent("POST", "/v1/namespaces"));
        assertFalse(RetryPolicy.isIdempotent("POST", "/v1/namespaces/demo/schema"));
        assertFalse(RetryPolicy.isIdempotent("POST", "/v1/namespaces/demo/branch"));
        assertFalse(RetryPolicy.isIdempotent("POST", "/v1/namespaces/demo/shards"));
        assertFalse(RetryPolicy.isIdempotent("POST", "/v1/unknown/route"));
    }

    @Test
    void retryAfterParsingSupportsDeltaSecondsAndHttpDate() {
        Instant now = Instant.parse("2026-12-10T10:00:00Z");
        assertEquals(Duration.ofSeconds(120), RetryPolicy.parseRetryAfter("120", now));
        assertEquals(Duration.ofSeconds(30), RetryPolicy.parseRetryAfter("Thu, 10 Dec 2026 10:00:30 GMT", now));
        assertEquals(Duration.ZERO, RetryPolicy.parseRetryAfter("Thu, 10 Dec 2026 09:59:00 GMT", now));
        assertNull(RetryPolicy.parseRetryAfter("not-a-date", now));
    }

    @Test
    void builderRejectsMissingOrInvalidConfig() {
        assertThrows(KoshaConfigException.class, () ->
                Kosha.builder().baseUrl("").apiKey("").build());
        assertThrows(KoshaConfigException.class, () ->
                Kosha.builder().baseUrl("http://localhost:8080").apiKey("").build());
        assertThrows(KoshaConfigException.class, () ->
                Kosha.builder().baseUrl("ftp://example.com").apiKey("sk-test").build());
        assertThrows(KoshaConfigException.class, () ->
                Kosha.builder().baseUrl("http://").apiKey("sk-test").build());
    }

    @Test
    void filterAndAggregationBuildersAndNormalizeFilter() throws Exception {
        assertEquals(MAPPER.readTree("{\"term\":{\"status\":\"open\"}}"), MAPPER.valueToTree(F.eq("status", "open")));
        assertEquals(MAPPER.readTree("{\"term\":{\"year\":\"2024\"}}"), MAPPER.valueToTree(F.eq("year", 2024)));
        assertEquals(MAPPER.readTree("{\"term\":{\"active\":\"true\"}}"), MAPPER.valueToTree(F.eq("active", true)));
        assertEquals(
                MAPPER.readTree("{\"terms\":{\"tag\":[\"a\",\"b\"]}}"),
                MAPPER.valueToTree(F.anyOf("tag", "a", "b")));
        assertEquals(
                MAPPER.readTree("{\"range\":{\"year\":{\"gte\":\"2020\",\"lt\":\"2025\"}}}"),
                MAPPER.valueToTree(F.range("year", Bounds.of().gte(2020).lt(2025))));
        assertEquals(
                MAPPER.readTree("{\"prefix\":{\"id\":\"doc-\"}}"),
                MAPPER.valueToTree(F.prefix("id", "doc-")));
        assertEquals(
                MAPPER.readTree("{\"exists\":{\"field\":\"title\"}}"),
                MAPPER.valueToTree(F.exists("title")));
        assertEquals(
                MAPPER.readTree("{\"bool\":{\"must_not\":[{\"exists\":{\"field\":\"title\"}}]}}"),
                MAPPER.valueToTree(F.missing("title")));
        assertEquals(
                MAPPER.readTree("{\"bool\":{\"must\":[{\"term\":{\"a\":\"1\"}},{\"term\":{\"b\":\"2\"}}]}}"),
                MAPPER.valueToTree(F.allOf(F.eq("a", 1), F.eq("b", 2))));
        assertEquals(
                MAPPER.readTree("{\"bool\":{\"should\":[{\"term\":{\"a\":\"1\"}},{\"term\":{\"b\":\"2\"}}],\"minimum_should_match\":1}}"),
                MAPPER.valueToTree(F.either(F.eq("a", "1"), F.eq("b", "2"))));
        assertEquals(
                MAPPER.readTree("{\"bool\":{\"must_not\":[{\"term\":{\"a\":\"1\"}}]}}"),
                MAPPER.valueToTree(F.not(F.eq("a", "1"))));
        assertEquals(
                MAPPER.readTree("{\"geo_distance\":{\"distance\":\"5km\",\"loc\":{\"lat\":48.85,\"lon\":2.35}}}"),
                MAPPER.valueToTree(F.geoDistance("loc", 48.85, 2.35, "5km")));

        Map<String, Map<String, Object>> sub = Map.of("avg_price", F.metric("avg", "price"));
        assertEquals(
                MAPPER.readTree("{\"terms\":{\"field\":\"status\",\"size\":10},\"aggs\":{\"avg_price\":{\"avg\":{\"field\":\"price\"}}}}"),
                MAPPER.valueToTree(F.terms("status", 10, sub)));
        assertEquals(
                MAPPER.readTree("{\"histogram\":{\"field\":\"price\",\"interval\":10.0}}"),
                MAPPER.valueToTree(F.histogram("price", 10.0)));
        assertEquals(
                MAPPER.readTree("{\"date_histogram\":{\"field\":\"at\",\"fixed_interval\":\"1d\"}}"),
                MAPPER.valueToTree(F.dateHistogram("at", "1d", null)));

        // normalizeFilter coerces hand-written numeric/boolean/date values inside value clauses.
        Map<String, Object> rawFilter = Map.of(
                "bool", Map.of(
                        "must", List.of(
                                Map.of("term", Map.of("year", 2024)),
                                Map.of("terms", Map.of("active", List.of(true, false))),
                                Map.of("range", Map.of("price", Map.of("gte", 10.0, "lt", 99.5))))));
        JsonNode normalized = MAPPER.valueToTree(F.normalizeFilter(rawFilter));
        assertEquals("2024", normalized.at("/bool/must/0/term/year").asText());
        assertEquals("true", normalized.at("/bool/must/1/terms/active/0").asText());
        assertEquals("10", normalized.at("/bool/must/2/range/price/gte").asText());
        assertEquals("99.5", normalized.at("/bool/must/2/range/price/lt").asText());
    }

    @Test
    void searchBodyAndNaturalLanguagePreset() throws Exception {
        WireModels.V1NamespaceSchema nl = KoshaSchemas.naturalLanguage();
        assertEquals(List.of("standard", "stop", "stem"), nl.defaultAnalyzer);
        assertEquals("or", nl.defaultOperator);

        Map<String, Object> body = Namespace.searchBody(
                "dark mode",
                SearchOptions.builder()
                        .limit(5)
                        .sort("-year", "id")
                        .highlight("text")
                        .highlightTags("<mark>", "</mark>")
                        .operator(QueryOperator.OR)
                        .consistency(Consistency.EVENTUAL)
                        .exactTotal(true)
                        .timings(true)
                        .build());

        JsonNode b = MAPPER.valueToTree(body);
        assertEquals("dark mode", b.get("query_text").asText());
        assertEquals(5, b.get("max_results").asInt());
        assertEquals("or", b.get("operator").asText());
        assertEquals("eventual", b.get("consistency").asText());
        assertTrue(b.get("exact_total_hits").asBoolean());
        assertTrue(b.get("timings").asBoolean());
        assertEquals(
                MAPPER.readTree("[{\"year\":{\"order\":\"desc\"}},{\"id\":{\"order\":\"asc\"}}]"),
                b.get("sort"));
        assertEquals(
                MAPPER.readTree("{\"fields\":{\"text\":{}},\"pre_tags\":[\"<mark>\"],\"post_tags\":[\"</mark>\"]}"),
                b.get("highlight"));

        // highlightTags without highlight is a config error.
        assertThrows(KoshaConfigException.class, () -> Namespace.searchBody(
                "q",
                SearchOptions.builder().highlightTags("<b>", "</b>").build()));

        // Unsupported rerank key is a config error.
        assertThrows(KoshaConfigException.class, () -> Namespace.searchBody(
                "q",
                SearchOptions.builder().rerank(Map.of("bad_key", 1)).build()));
    }

    // ── Local HttpServer mock helper ────────────────────────────────────────

    record MockRequest(String method, String path, Map<String, List<String>> headers, String body) {}

    record MockResponse(int status, Map<String, String> headers, String body) {
        static MockResponse ok(String body) {
            return new MockResponse(200, Map.of(), body);
        }

        static MockResponse of(int status, String body) {
            return new MockResponse(status, Map.of(), body);
        }
    }

    @FunctionalInterface
    interface MockHandler {
        MockResponse handle(MockRequest req) throws Exception;
    }

    private static final class LocalServer implements AutoCloseable {
        final HttpServer server;
        final String baseUrl;

        LocalServer(MockHandler handler) throws IOException {
            this.server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            this.server.setExecutor(Executors.newCachedThreadPool());
            this.server.createContext("/", (HttpExchange ex) -> {
                try {
                    String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                    MockRequest req = new MockRequest(
                            ex.getRequestMethod(),
                            ex.getRequestURI().toString(),
                            ex.getRequestHeaders(),
                            body);
                    MockResponse resp = handler.handle(req);
                    ex.getResponseHeaders().set("Content-Type", "application/json");
                    resp.headers().forEach((k, v) -> ex.getResponseHeaders().set(k, v));
                    byte[] out = resp.body().getBytes(StandardCharsets.UTF_8);
                    ex.sendResponseHeaders(resp.status(), out.length);
                    try (OutputStream os = ex.getResponseBody()) {
                        os.write(out);
                    }
                } catch (Exception e) {
                    byte[] out = ("{\"error\":\"" + e.getMessage() + "\"}").getBytes(StandardCharsets.UTF_8);
                    ex.sendResponseHeaders(500, out.length);
                    try (OutputStream os = ex.getResponseBody()) {
                        os.write(out);
                    }
                }
            });
            this.server.start();
            this.baseUrl = "http://127.0.0.1:" + this.server.getAddress().getPort();
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }

    // ── Retry / transport tests ─────────────────────────────────────────────

    @Test
    void retryPolicyRetries503HonoursRetryAfterAndReplaysBody() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        List<String> bodies = new CopyOnWriteArrayList<>();

        try (LocalServer srv = new LocalServer(req -> {
            bodies.add(req.body());
            if (calls.getAndIncrement() == 0) {
                return new MockResponse(
                        503,
                        Map.of("X-Request-Id", "req-1"),
                        "{\"code\":\"unavailable\",\"error\":\"busy\",\"retryable\":true,\"retry_after_ms\":10}");
            }
            return MockResponse.ok("{\"results\":[],\"total_hits\":0,\"total_hits_relation\":\"eq\"}");
        })) {
            Kosha client = Kosha.builder()
                    .baseUrl(srv.baseUrl)
                    .apiKey("sk-test")
                    .retryPolicy(RetryPolicy.builder()
                            .maxAttempts(3)
                            .baseDelay(Duration.ofMillis(5))
                            .build())
                    .build();

            SearchResult res = client.namespace("demo").search("hello");
            assertEquals(0, res.total());
            assertEquals(2, calls.get());
            assertEquals(2, bodies.size());
            assertEquals(bodies.get(0), bodies.get(1), "request payload must be replayed byte-for-byte");
        }
    }

    @Test
    void retryBodyRetryableFalseWinsOver429Status() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        try (LocalServer srv = new LocalServer(req -> {
            calls.incrementAndGet();
            return MockResponse.of(
                    429,
                    "{\"code\":\"namespace_quota_exceeded\",\"error\":\"quota\",\"retryable\":false,\"request_id\":\"req-q\"}");
        })) {
            Kosha client = Kosha.builder()
                    .baseUrl(srv.baseUrl)
                    .apiKey("sk-test")
                    .build();

            KoshaException err = assertThrows(KoshaException.class, () -> client.namespace("demo").search("x"));
            assertTrue(err.isRateLimited());
            assertEquals("namespace_quota_exceeded", err.code());
            assertFalse(err.retryable());
            assertEquals("req-q", err.requestId());
            assertEquals(1, err.attempts());
            assertEquals(1, calls.get());
        }
    }

    @Test
    void retryAbortsImmediatelyWhenRetryAfterExceedsMaxOrTotalBudget() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        try (LocalServer srv = new LocalServer(req -> {
            calls.incrementAndGet();
            return new MockResponse(
                    429,
                    Map.of("Retry-After", "120", "X-Request-Id", "req-429"),
                    "{\"code\":\"tenant_qps_exceeded\",\"error\":\"slow down\",\"retryable\":true}");
        })) {
            Kosha client = Kosha.builder()
                    .baseUrl(srv.baseUrl)
                    .apiKey("sk-test")
                    .retryPolicy(RetryPolicy.builder()
                            .maxAttempts(3)
                            .maxRetryAfter(Duration.ofSeconds(1))
                            .build())
                    .build();

            long start = System.nanoTime();
            KoshaException err = assertThrows(KoshaException.class, () -> client.whoami());
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

            assertTrue(err.isRateLimited());
            assertEquals(120_000L, err.retryAfterMs());
            assertEquals("req-429", err.requestId());
            assertEquals(1, err.attempts());
            assertEquals(1, calls.get());
            assertTrue(elapsedMs < 1000, "must not sleep when Retry-After > maxRetryAfter");
        }

        // totalBudget check.
        AtomicInteger budgetCalls = new AtomicInteger();
        try (LocalServer srv = new LocalServer(req -> {
            budgetCalls.incrementAndGet();
            return MockResponse.of(
                    503,
                    "{\"code\":\"unavailable\",\"error\":\"busy\",\"retryable\":true,\"retry_after_ms\":1000}");
        })) {
            Kosha client = Kosha.builder()
                    .baseUrl(srv.baseUrl)
                    .apiKey("sk-test")
                    .retryPolicy(RetryPolicy.builder()
                            .maxAttempts(3)
                            .totalBudget(Duration.ofMillis(200))
                            .build())
                    .build();

            long start = System.nanoTime();
            KoshaException err = assertThrows(KoshaException.class, () -> client.listNamespaces());
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

            assertEquals(503, err.status());
            assertEquals(1, budgetCalls.get());
            assertTrue(elapsedMs < 500, "must not sleep past totalBudget");
        }
    }

    @Test
    void unknownOutcomeOverridesRetryableAndRespectsIdempotency() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        try (LocalServer srv = new LocalServer(req -> {
            int n = calls.incrementAndGet();
            if (req.path().endsWith("/flush") && n == 2) {
                return MockResponse.ok("{\"status\":\"ok\"}");
            }
            String retryableFlag = req.path().endsWith("/flush") ? "false" : "true";
            return MockResponse.of(
                    503,
                    "{\"code\":\"unavailable\",\"error\":\"timeout\",\"retryable\":" + retryableFlag
                            + ",\"details\":{\"outcome\":\"unknown\"}}");
        })) {
            Kosha client = Kosha.builder()
                    .baseUrl(srv.baseUrl)
                    .apiKey("sk-test")
                    .retryPolicy(RetryPolicy.builder()
                            .maxAttempts(3)
                            .baseDelay(Duration.ofMillis(2))
                            .build())
                    .build();

            // Non-idempotent POST /v1/namespaces: tried once even though retryable: true.
            assertThrows(KoshaException.class, () -> client.createNamespace("ns1", null));
            assertEquals(1, calls.get());

            // With retryNonIdempotent(true): retries up to maxAttempts.
            calls.set(0);
            CallOptions optIn = CallOptions.builder().retryNonIdempotent(true).build();
            assertThrows(KoshaException.class, () -> client.createNamespace("ns1", null, optIn));
            assertEquals(3, calls.get());

            // Idempotent POST /v1/namespaces/ns1/flush: retried even though retryable: false.
            calls.set(0);
            WireModels.V1FlushResponse flushed = client.namespace("ns1").flush();
            assertEquals("ok", flushed.status);
            assertEquals(2, calls.get());
        }
    }

    @Test
    void timeoutRespectsIdempotencyAndConnectionRefusedAlwaysRetries() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        try (LocalServer srv = new LocalServer(req -> {
            int n = calls.incrementAndGet();
            if (n == 1) {
                Thread.sleep(400);
            }
            return MockResponse.ok("{\"results\":[],\"total_hits\":0,\"total_hits_relation\":\"eq\"}");
        })) {
            Kosha client = Kosha.builder()
                    .baseUrl(srv.baseUrl)
                    .apiKey("sk-test")
                    .timeout(Duration.ofMillis(120))
                    .retryPolicy(RetryPolicy.builder()
                            .maxAttempts(3)
                            .baseDelay(Duration.ofMillis(5))
                            .build())
                    .build();

            // Non-idempotent createNamespace times out -> 1 attempt.
            KoshaTimeoutException te = assertThrows(
                    KoshaTimeoutException.class,
                    () -> client.createNamespace("ns1", null));
            assertEquals("transport", te.kind());
            assertEquals(1, te.attempts());
            assertEquals(1, calls.get());

            // Idempotent search times out once -> retried and succeeds on attempt 2.
            calls.set(0);
            SearchResult res = client.namespace("ns1").search("q");
            assertEquals(0, res.total());
            assertEquals(2, calls.get());
        }

        // Closed port -> connection refused (before-write) retries even non-idempotent POST /v1/namespaces.
        int closedPort;
        try (ServerSocket ss = new ServerSocket(0)) {
            closedPort = ss.getLocalPort();
        }
        Kosha closedClient = Kosha.builder()
                .baseUrl("http://127.0.0.1:" + closedPort)
                .apiKey("sk-test")
                .retryPolicy(RetryPolicy.builder()
                        .maxAttempts(2)
                        .baseDelay(Duration.ofMillis(5))
                        .build())
                .build();
        KoshaConnectionException ce = assertThrows(
                KoshaConnectionException.class,
                () -> closedClient.createNamespace("ns1", null));
        assertEquals("transport", ce.kind());
        assertEquals(2, ce.attempts());
    }

    // ── Bulk indexer tests ──────────────────────────────────────────────────

    @Test
    void bulkIndexBatchesDedupesByteCapsCjkAndHandlesFailures() throws Exception {
        List<List<String>> seenBatches = new CopyOnWriteArrayList<>();
        List<Integer> bodyLengths = new CopyOnWriteArrayList<>();

        try (LocalServer srv = new LocalServer(req -> {
            byte[] raw = req.body().getBytes(StandardCharsets.UTF_8);
            bodyLengths.add(raw.length);
            JsonNode v = MAPPER.readTree(raw);
            List<String> ids = new ArrayList<>();
            for (JsonNode d : v.get("documents")) {
                ids.add(d.get("id").asText());
            }
            seenBatches.add(ids);
            if (ids.contains("fail")) {
                return MockResponse.of(413, "{\"code\":\"payload_too_large\",\"error\":\"too big\",\"retryable\":false}");
            }
            return MockResponse.ok("{\"indexed_count\":" + ids.size() + "}");
        })) {
            Kosha client = Kosha.builder().baseUrl(srv.baseUrl).apiKey("sk-test").build();

            // 1. Coalescing duplicate IDs within batch + count cap.
            List<WireModels.V1Document> docs = List.of(
                    new WireModels.V1Document().withId("a").withFields(List.of(
                            new WireModels.V1Field().withName("v").withFieldType("Text").withValue("v1"))),
                    new WireModels.V1Document().withId("a").withFields(List.of(
                            new WireModels.V1Field().withName("v").withFieldType("Text").withValue("v2"))),
                    new WireModels.V1Document().withId("b").withFields(List.of()),
                    new WireModels.V1Document().withId("c").withFields(List.of()));

            BulkResult res = client.nativeNamespace("demo").bulkIndex(
                    docs,
                    BulkOptions.builder().maxDocsPerBatch(2).concurrency(1).build());
            assertEquals(3, res.indexed());
            assertEquals(2, res.batches());
            assertTrue(res.failures().isEmpty());
            assertEquals(List.of(List.of("a", "b"), List.of("c")), seenBatches);

            // 2. Exact UTF-8 byte cap with multibyte CJK payload matching conformance bulk.byte_cap_body.
            seenBatches.clear();
            bodyLengths.clear();
            List<WireModels.V1Document> cjkDocs = new ArrayList<>();
            String cjkBase = "検索エンジンのテスト".repeat(6) + " ";
            for (int i = 0; i < 30; i++) {
                String id = String.format("u%02d", i);
                String val = cjkBase + String.format("%03d", i);
                cjkDocs.add(new WireModels.V1Document()
                        .withId(id)
                        .withFields(List.of(
                                new WireModels.V1Field().withName("title").withFieldType("Text").withValue(val))));
            }
            BulkResult cjkRes = client.nativeNamespace("demo").bulkIndex(
                    cjkDocs,
                    BulkOptions.builder()
                            .maxBytesPerBatch(4096)
                            .concurrency(1)
                            .onError(BulkOptions.OnError.CONTINUE)
                            .build());
            assertEquals(30, cjkRes.indexed());
            assertEquals(2, cjkRes.batches());
            assertTrue(cjkRes.failures().isEmpty());
            for (int len : bodyLengths) {
                assertTrue(len <= 4096, "body length " + len + " exceeded 4096");
            }

            // 3. onError = STOP throws BulkException with partial progress.
            List<WireModels.V1Document> mixedDocs = List.of(
                    new WireModels.V1Document().withId("ok1").withFields(List.of()),
                    new WireModels.V1Document().withId("fail").withFields(List.of()),
                    new WireModels.V1Document().withId("ok2").withFields(List.of()));
            BulkException be = assertThrows(BulkException.class, () ->
                    client.nativeNamespace("demo").bulkIndex(
                            mixedDocs,
                            BulkOptions.builder()
                                    .maxDocsPerBatch(1)
                                    .concurrency(1)
                                    .onError(BulkOptions.OnError.STOP)
                                    .build()));
            assertEquals(1, be.result().indexed());
            assertEquals(2, be.result().batches());
            assertEquals(1, be.result().failures().size());
            assertEquals(List.of("fail"), be.result().failures().get(0).ids());
            assertEquals(413, be.status());

            // 4. onError = CONTINUE lands ok1 and ok2 and records failure for fail.
            BulkResult contRes = client.nativeNamespace("demo").bulkIndex(
                    mixedDocs,
                    BulkOptions.builder()
                            .maxDocsPerBatch(1)
                            .concurrency(1)
                            .onError(BulkOptions.OnError.CONTINUE)
                            .build());
            assertEquals(2, contRes.indexed());
            assertEquals(3, contRes.batches());
            assertEquals(1, contRes.failures().size());
            assertEquals(List.of("fail"), contRes.failures().get(0).ids());
        }
    }

    @Test
    void bulkIndexEnforcesInFlightIdBarrier() throws Exception {
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        List<String> order = Collections.synchronizedList(new ArrayList<>());

        try (LocalServer srv = new LocalServer(req -> {
            JsonNode v = MAPPER.readTree(req.body());
            String val = v.at("/documents/0/fields/0/value").asText();
            if ("first".equals(val)) {
                firstStarted.countDown();
                releaseFirst.await(2, TimeUnit.SECONDS);
            }
            order.add(val);
            return MockResponse.ok("{\"indexed_count\":1}");
        })) {
            Kosha client = Kosha.builder().baseUrl(srv.baseUrl).apiKey("sk-test").build();
            Thread releaser = new Thread(() -> {
                try {
                    firstStarted.await(2, TimeUnit.SECONDS);
                    Thread.sleep(60);
                    releaseFirst.countDown();
                } catch (InterruptedException ignored) {
                }
            });
            releaser.start();

            BulkResult res = client.namespace("demo").bulkUpsert(
                    List.of(
                            Map.of("id", "same", "v", "first"),
                            Map.of("id", "other", "v", "middle"),
                            Map.of("id", "same", "v", "second")),
                    BulkOptions.builder().maxDocsPerBatch(1).concurrency(2).build());
            releaser.join(2000);

            assertEquals(3, res.indexed());
            assertTrue(order.indexOf("first") < order.indexOf("second"),
                    "in-flight ID barrier must ensure 'first' finishes before 'second': " + order);
        }
    }

    // ── Cursor pagination tests ─────────────────────────────────────────────

    @Test
    void paginateAdvancesCursorSupportsSortAndListExtractionAndRejectsInvalidOptions() throws Exception {
        // Test sortValueOf directly for multi-valued keyword lists.
        assertEquals("a", SearchAllIterator.sortValueOf("[\"b\",\"a\",\"c\"]", false));
        assertEquals("c", SearchAllIterator.sortValueOf("[\"b\",\"a\",\"c\"]", true));
        assertEquals("", SearchAllIterator.sortValueOf("[]", false));
        assertEquals("plain", SearchAllIterator.sortValueOf("plain", false));

        // Test hit.sort preference in cursorFor.
        WireModels.V1ScoredDocument hitWithSort = new WireModels.V1ScoredDocument()
                .withDocId("d9")
                .withSort(List.of("k2", "d9"));
        assertEquals(
                List.of("k2", "d9"),
                SearchAllIterator.cursorFor(hitWithSort, List.of("tag", "_id"), List.of(false, false)));

        AtomicInteger page = new AtomicInteger();
        try (LocalServer srv = new LocalServer(req -> {
            JsonNode v = MAPPER.readTree(req.body());
            int n = page.getAndIncrement();
            if (n == 0) {
                assertNull(v.get("search_after"));
                // Ensure sort field is preserved in source_includes and removed from source_excludes.
                return MockResponse.ok(
                        "{\"results\":[{\"doc_id\":\"d1\",\"score\":1.0,\"fields\":[{\"name\":\"tags\",\"field_type\":\"Keyword\",\"value\":\"[\\\"k2\\\",\\\"k1\\\"]\"}]},"
                                + "{\"doc_id\":\"d2\",\"score\":1.0,\"fields\":[{\"name\":\"tags\",\"field_type\":\"Keyword\",\"value\":\"[\\\"k5\\\",\\\"k3\\\"]\"}]}],"
                                + "\"total_hits\":3,\"total_hits_relation\":\"eq\"}");
            }
            assertEquals(MAPPER.readTree("[\"k3\",\"d2\"]"), v.get("search_after"));
            return MockResponse.ok(
                    "{\"results\":[{\"doc_id\":\"d3\",\"score\":1.0,\"fields\":[{\"name\":\"tags\",\"field_type\":\"Keyword\",\"value\":\"[\\\"k9\\\"]\"}]}],"
                            + "\"total_hits\":3,\"total_hits_relation\":\"eq\"}");
        })) {
            Kosha client = Kosha.builder().baseUrl(srv.baseUrl).apiKey("sk-test").build();
            WireModels.KoshaServiceSearchBody req = new WireModels.KoshaServiceSearchBody()
                    .withQueryText("")
                    .withSort(List.of(Map.of("tags", Map.of("order", "asc"))))
                    .withSourceIncludes(List.of("title"))
                    .withSourceExcludes(List.of("tags"));

            List<String> ids = new ArrayList<>();
            for (WireModels.V1ScoredDocument h : client.nativeNamespace("demo").searchAll(req, 2)) {
                ids.add(h.docId);
            }
            assertEquals(List.of("d1", "d2", "d3"), ids);

            // Reject invalid pagination options.
            assertThrows(KoshaConfigException.class, () ->
                    client.nativeNamespace("demo").searchAll(
                            new WireModels.KoshaServiceSearchBody().withQueryText("").withFrom(10L), 10));
            assertThrows(KoshaConfigException.class, () ->
                    client.nativeNamespace("demo").searchAll(
                            new WireModels.KoshaServiceSearchBody().withQueryText("").withSearchAfter(List.of("a")), 10));
            assertThrows(KoshaConfigException.class, () ->
                    client.nativeNamespace("demo").searchAll(
                            new WireModels.KoshaServiceSearchBody().withQueryText("").withMode("semantic"), 10));
            assertThrows(KoshaConfigException.class, () ->
                    client.nativeNamespace("demo").searchAll(
                            new WireModels.KoshaServiceSearchBody().withQueryText("").withMode("hybrid"), 10));
            assertThrows(KoshaConfigException.class, () ->
                    client.namespace("demo").iterate(
                            "q",
                            SearchOptions.builder().highlight("title").build(),
                            10));
            assertThrows(KoshaConfigException.class, () ->
                    client.namespace("demo").iterate(
                            "q",
                            SearchOptions.builder().offset(5).build(),
                            10));
        }
    }

    // ── searchMany, setShards, Namespace facade end-to-end mock tests ───────

    @Test
    void searchManyPreservesOrderIsolatesErrorsAndFacadeEndpointsWork() throws Exception {
        List<String> seenPaths = new CopyOnWriteArrayList<>();
        try (LocalServer srv = new LocalServer(req -> {
            seenPaths.add(req.method() + " " + req.path());
            if (req.path().equals("/v1/namespaces") && req.method().equals("POST")) {
                return MockResponse.of(409, "{\"code\":\"already_exists\",\"error\":\"exists\",\"retryable\":false}");
            }
            if (req.path().endsWith("/shards")) {
                JsonNode v = MAPPER.readTree(req.body());
                return MockResponse.ok("{\"namespace\":\"demo\",\"shards\":" + v.get("shards").asInt() + ",\"changed\":true}");
            }
            if (req.path().endsWith("/search")) {
                JsonNode v = MAPPER.readTree(req.body());
                String q = v.get("query_text").asText();
                if ("bad".equals(q)) {
                    return MockResponse.of(400, "{\"code\":\"invalid_query\",\"error\":\"bad query\",\"retryable\":false}");
                }
                if (v.has("search_after")) {
                    // Namespace.get("2")
                    return MockResponse.ok(
                            "{\"results\":[{\"doc_id\":\"2\",\"score\":1.0,\"fields\":[{\"name\":\"year\",\"field_type\":\"Float\",\"value\":\"2023\"},{\"name\":\"id\",\"field_type\":\"Keyword\",\"value\":\"2\"}]}],\"total_hits\":1,\"total_hits_relation\":\"eq\"}");
                }
                return MockResponse.ok(
                        "{\"results\":[{\"doc_id\":\"hit-" + q + "\",\"score\":1.5,\"fields\":[{\"name\":\"title\",\"field_type\":\"Text\",\"value\":\"" + q + "\"}]}],\"total_hits\":1,\"total_hits_relation\":\"eq\"}");
            }
            if (req.path().endsWith("/branch") && req.method().equals("POST")) {
                return MockResponse.ok("{\"name\":\"br1\"}");
            }
            if (req.path().endsWith("/branches") && req.method().equals("GET")) {
                return MockResponse.ok("{\"branches\":[{\"name\":\"br1\"}]}");
            }
            if (req.path().endsWith("/branch") && req.method().equals("DELETE")) {
                return MockResponse.ok("{}");
            }
            return MockResponse.ok("{}");
        })) {
            Kosha client = Kosha.builder().baseUrl(srv.baseUrl).apiKey("sk-test").build();
            Namespace ns = client.namespace(
                    "demo",
                    NamespaceOptions.builder().consistency(Consistency.STRONG).build());

            // create with existOk=true returns false on 409.
            assertFalse(ns.create(null, true));
            assertThrows(KoshaException.class, () -> ns.create(null, false));

            // setShards validation & success.
            WireModels.V1PutShardsResponse shardsResp = client.setShards("demo", 8);
            assertEquals(8L, shardsResp.shards);
            assertEquals(Boolean.TRUE, shardsResp.changed);
            assertThrows(KoshaConfigException.class, () -> ns.setShards(0));
            assertThrows(KoshaConfigException.class, () -> ns.setShards(257));

            // get(id) returns Optional<Map<String, Object>>.
            Optional<Map<String, Object>> got = ns.get("2");
            assertTrue(got.isPresent());
            assertEquals(2023L, got.get().get("year"));

            // searchMany preserves input order & isolates failures.
            List<SearchOutcome> outcomes = ns.searchMany(
                    List.of(SearchQuery.of("one"), SearchQuery.of("bad"), SearchQuery.of("two")),
                    2);
            assertEquals(3, outcomes.size());
            assertEquals(0, outcomes.get(0).index());
            assertTrue(outcomes.get(0).isOk());
            assertEquals("hit-one", outcomes.get(0).getOrThrow().hits().get(0).id());
            assertTrue(outcomes.get(1).isError());
            assertTrue(outcomes.get(1).error().isInvalidArgument());
            assertEquals("hit-two", outcomes.get(2).getOrThrow().hits().get(0).id());

            // Concurrency cap 32 enforced.
            assertThrows(KoshaConfigException.class, () ->
                    ns.searchMany(List.of(), Namespace.MAX_SEARCH_MANY_CONCURRENCY + 1));

            // Semantic & hybrid validation.
            assertThrows(KoshaConfigException.class, () ->
                    ns.semanticSearch("emb", SemanticOptions.builder().build()));
            assertThrows(KoshaConfigException.class, () ->
                    ns.hybridSearch("", "emb", HybridOptions.defaults()));

            // Branches.
            Namespace br = ns.createBranch("br1");
            assertEquals("br1", br.name());
            assertEquals(1, ns.listBranches().size());
            br.deleteBranch();

            // Raw escape hatch.
            JsonNode raw = client.request("POST", "/v1/namespaces/demo/search", Map.of("query_text", "raw"));
            assertEquals("hit-raw", raw.at("/results/0/doc_id").asText());
        }
    }
}
