package com.decoverai.kosha;

import static org.junit.jupiter.api.Assertions.*;

import com.decoverai.kosha.generated.WireModels;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

/**
 * Shared SDK conformance suite ({@code clients/conformance}), Java runner.
 *
 * <p>Run offline schema self-check with {@code mvn test}; run live conformance suite with
 * {@code KOSHA_CONFORMANCE_URL=... mvn test -Dtest=ConformanceTest}.
 */
class ConformanceTest {
    private static final String CONF_LANG = "java";
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Pattern TEMPLATE_RE = Pattern.compile("\\{i(?:%(\\d+))?(?::0(\\d+))?\\}");
    private static final Pattern SLUG_RE = Pattern.compile("[^a-z0-9]+");

    private static final Set<String> SUPPORTED_OPS = Set.of(
            "create_namespace",
            "list_namespaces",
            "delete_namespace",
            "put_schema",
            "get_schema",
            "upsert",
            "merge",
            "exists",
            "search",
            "search_all",
            "bulk_index",
            "delete_by_query",
            "flush",
            "stats",
            "whoami",
            "list_embedding_models",
            "raw_request");

    private static final Set<String> SUPPORTED_MATCHERS = Set.of(
            "ok",
            "ids",
            "ids_unordered",
            "ids_include",
            "total_hits",
            "count",
            "unique",
            "indexed",
            "batches",
            "failed_ids",
            "error",
            "attempts",
            "attempts_min",
            "min_elapsed_ms",
            "max_elapsed_ms");

    private static Path confRoot() {
        return Path.of("..").resolve("conformance").normalize();
    }

    private static String envOr(String name, String fallback) {
        String v = System.getenv(name);
        return (v == null || v.isEmpty()) ? fallback : v;
    }

    @Test
    void conformanceRunnerImplementsSchema() throws Exception {
        JsonNode schema = MAPPER.readTree(Files.readString(confRoot().resolve("case.schema.json")));

        Set<String> wantOps = new TreeSet<>();
        for (JsonNode op : schema.at("/$defs/op/enum")) {
            wantOps.add(op.asText());
        }
        assertEquals(wantOps, new TreeSet<>(SUPPORTED_OPS), "conformance ops mismatch");

        Set<String> wantMatchers = new TreeSet<>();
        Iterator<String> fieldNames = schema.at("/$defs/expect/properties").fieldNames();
        while (fieldNames.hasNext()) {
            wantMatchers.add(fieldNames.next());
        }
        assertEquals(wantMatchers, new TreeSet<>(SUPPORTED_MATCHERS), "conformance matchers mismatch");

        assertEquals("d0007", renderTemplate("d{i:04}", 7));
        assertEquals("t2", renderTemplate("t{i%7}", 23));
        assertEquals("x02-23", renderTemplate("x{i%7:02}-{i}", 23));
    }

    @Test
    void conformanceSuite() throws Exception {
        String confUrl = System.getenv("KOSHA_CONFORMANCE_URL");
        Assumptions.assumeTrue(
                confUrl != null && !confUrl.isEmpty(),
                "KOSHA_CONFORMANCE_URL not set; skipping live conformance suite");

        String confControl = envOr("KOSHA_CONFORMANCE_CONTROL", "");
        String defaultRunId = Long.toHexString(System.currentTimeMillis() % 2_176_782_336L);
        String runId = envOr("KOSHA_CONFORMANCE_RUN_ID", defaultRunId);

        Map<String, String> keys = Map.of(
                "default", envOr("KOSHA_CONFORMANCE_API_KEY", "sk-kosha-dev"),
                "small", envOr("KOSHA_CONFORMANCE_SMALL_KEY", "sk-conformance-small"),
                "limited", envOr("KOSHA_CONFORMANCE_LIMITED_KEY", "sk-conformance-limited"),
                "invalid", "sk-conformance-invalid");

        String big = "x".repeat(5000);
        HttpClient controlHttp = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(10))
                .build();

        List<Path> caseFiles;
        try (Stream<Path> s = Files.list(confRoot().resolve("cases"))) {
            caseFiles = s.filter(p -> p.toString().endsWith(".json")).sorted().toList();
        }
        assertFalse(caseFiles.isEmpty(), "no conformance case files found");

        List<JsonNode> cases = new ArrayList<>();
        for (Path file : caseFiles) {
            JsonNode arr = MAPPER.readTree(Files.readString(file));
            for (JsonNode c : arr) {
                cases.add(c);
            }
        }

        for (JsonNode c : cases) {
            String caseId = c.get("id").asText();
            JsonNode faults = c.get("faults");
            boolean hasFaults = faults != null && faults.isArray() && !faults.isEmpty();
            boolean needsProxy = hasFaults;
            if (!needsProxy) {
                for (JsonNode step : c.get("steps")) {
                    JsonNode exp = step.get("expect");
                    if (exp != null && (exp.has("attempts") || exp.has("attempts_min"))) {
                        needsProxy = true;
                        break;
                    }
                }
            }
            if (needsProxy && confControl.isEmpty()) {
                continue;
            }

            String key = CONF_LANG + "-" + runId + "-" + caseId;
            String ns = "conf-" + CONF_LANG + "-" + runId + "-" + SLUG_RE.matcher(caseId).replaceAll("-");
            String tenant = c.has("tenant") && !c.get("tenant").asText().isEmpty()
                    ? c.get("tenant").asText()
                    : "default";
            String apiKey = keys.get(tenant);
            assertNotNull(apiKey, "unknown tenant " + tenant);

            String failure = null;
            try {
                if (hasFaults) {
                    Map<String, Object> faultReq = new LinkedHashMap<>();
                    faultReq.put("case", key);
                    faultReq.put("rules", MAPPER.convertValue(faults, Object.class));
                    controlCall(controlHttp, confControl, "POST", "/faults", faultReq);
                }

                if (c.has("setup") && c.get("setup").isArray()) {
                    Kosha setupClient = buildClient(confUrl, apiKey, null);
                    for (JsonNode setupStep : c.get("setup")) {
                        OpOutcome setupOut = runOp(setupClient, setupStep, ns, big, key + "#setup");
                        if (setupOut.error != null) {
                            fail("case " + caseId + " setup " + setupStep.get("op").asText()
                                    + " failed: " + setupOut.error.getMessage(), setupOut.error);
                        }
                    }
                }

                JsonNode steps = c.get("steps");
                stepsLoop:
                for (int idx = 0; idx < steps.size(); idx++) {
                    JsonNode step = steps.get(idx);
                    String tag = key + "#" + idx;
                    JsonNode expectRaw = step.has("expect") ? step.get("expect") : MAPPER.createObjectNode();
                    JsonNode want = substitute(expectRaw, ns, big);

                    Kosha stepClient = buildClient(confUrl, apiKey, step.get("client"));
                    long started = System.nanoTime();
                    OpOutcome out = runOp(stepClient, step, ns, big, tag);
                    long elapsedMs = (System.nanoTime() - started) / 1_000_000L;

                    if (!want.has("error") && out.error != null) {
                        failure = "case " + caseId + " step " + idx + " (" + step.get("op").asText()
                                + ") failed unexpectedly: " + out.error;
                        break;
                    }

                    List<String> matcherNames = new ArrayList<>();
                    want.fieldNames().forEachRemaining(matcherNames::add);
                    Collections.sort(matcherNames);

                    for (String name : matcherNames) {
                        JsonNode expected = want.get(name);
                        String errMsg = checkMatcher(
                                name, expected, out, elapsedMs, controlHttp, confControl, key, tag);
                        if (errMsg != null) {
                            failure = "case " + caseId + " step " + idx + " (" + step.get("op").asText()
                                    + ") matcher " + name + ": " + errMsg;
                            break stepsLoop;
                        }
                    }
                }
            } finally {
                if (hasFaults && !confControl.isEmpty()) {
                    try {
                        controlCall(controlHttp, confControl, "DELETE", "/faults?case=" + key, null);
                    } catch (Exception ignored) {
                    }
                }
                try {
                    Kosha cleanupClient = Kosha.builder()
                            .baseUrl(confUrl)
                            .apiKey(apiKey)
                            .retryPolicy(RetryPolicy.builder().maxAttempts(1).build())
                            .build();
                    cleanupClient.deleteNamespace(
                            ns,
                            CallOptions.builder().header("X-Conformance-Case", key + "#cleanup").build());
                } catch (Exception ignored) {
                }
            }

            if (failure != null) {
                fail(failure);
            }
        }
    }

    private static final class ConfResult {
        List<String> ids = new ArrayList<>();
        @Nullable Long totalHits;
        @Nullable Long count;
        @Nullable Long indexed;
        @Nullable Long batches;
        List<String> failedIds = new ArrayList<>();

        static ConfResult withIds(List<String> ids) {
            ConfResult r = new ConfResult();
            r.ids = ids;
            r.count = (long) ids.size();
            return r;
        }
    }

    private record OpOutcome(ConfResult result, @Nullable KoshaException error) {}

    private static Kosha buildClient(String baseUrl, String apiKey, @Nullable JsonNode cfg) {
        Kosha.Builder builder = Kosha.builder().baseUrl(baseUrl).apiKey(apiKey);
        if (cfg != null && cfg.isObject()) {
            if (cfg.has("timeout_ms") && !cfg.get("timeout_ms").isNull()) {
                builder.timeout(Duration.ofMillis(cfg.get("timeout_ms").asLong()));
            }
            RetryPolicy.Builder rp = RetryPolicy.builder();
            if (cfg.has("max_attempts") && !cfg.get("max_attempts").isNull()) {
                rp.maxAttempts(cfg.get("max_attempts").asInt());
            }
            if (cfg.has("total_budget_ms") && !cfg.get("total_budget_ms").isNull()) {
                rp.totalBudget(Duration.ofMillis(cfg.get("total_budget_ms").asLong()));
            }
            builder.retryPolicy(rp.build());
        }
        return builder.build();
    }

    private static OpOutcome runOp(
            Kosha client,
            JsonNode step,
            String ns,
            String big,
            String tag) throws Exception {
        String op = step.get("op").asText();
        JsonNode argsNode = step.has("args") && !step.get("args").isNull()
                ? substitute(step.get("args"), ns, big)
                : MAPPER.createObjectNode();

        String target = argsNode.has("namespace") && argsNode.get("namespace").isTextual()
                ? argsNode.get("namespace").asText()
                : ns;

        CallOptions.Builder callOptsBuilder = CallOptions.builder().header("X-Conformance-Case", tag);
        JsonNode clientCfg = step.get("client");
        if (clientCfg != null && clientCfg.has("retry_non_idempotent")
                && clientCfg.get("retry_non_idempotent").asBoolean()) {
            callOptsBuilder.retryNonIdempotent(true);
        }
        CallOptions callOpts = callOptsBuilder.build();

        try {
            switch (op) {
                case "create_namespace" -> {
                    WireModels.V1NamespaceSchema schema = argsNode.has("schema") && !argsNode.get("schema").isNull()
                            ? MAPPER.treeToValue(argsNode.get("schema"), WireModels.V1NamespaceSchema.class)
                            : null;
                    client.createNamespace(target, schema, callOpts);
                    return new OpOutcome(new ConfResult(), null);
                }
                case "list_namespaces" -> {
                    WireModels.V1ListNamespacesResponse r = client.listNamespaces(callOpts);
                    List<String> ids = new ArrayList<>();
                    if (r.namespaces != null) {
                        for (WireModels.V1ListedNamespace n : r.namespaces) {
                            if (n.name != null) {
                                ids.add(n.name);
                            }
                        }
                    }
                    return new OpOutcome(ConfResult.withIds(ids), null);
                }
                case "whoami" -> {
                    WireModels.V1WhoAmIResponse r = client.whoami(callOpts);
                    List<String> scopes = (r.key != null && r.key.scopes != null) ? r.key.scopes : List.of();
                    return new OpOutcome(ConfResult.withIds(scopes), null);
                }
                case "list_embedding_models" -> {
                    WireModels.V1ListEmbeddingModelsResponse r = client.listEmbeddingModels(callOpts);
                    List<String> ids = new ArrayList<>();
                    if (r.models != null) {
                        for (WireModels.V1EmbeddingModel m : r.models) {
                            if (m.model != null) {
                                ids.add(m.model);
                            }
                        }
                    }
                    return new OpOutcome(ConfResult.withIds(ids), null);
                }
                case "delete_namespace" -> {
                    client.deleteNamespace(target, callOpts);
                    return new OpOutcome(new ConfResult(), null);
                }
                case "put_schema" -> {
                    WireModels.V1NamespaceSchema schema =
                            MAPPER.treeToValue(argsNode.get("schema"), WireModels.V1NamespaceSchema.class);
                    client.nativeNamespace(target).putSchema(schema, callOpts);
                    return new OpOutcome(new ConfResult(), null);
                }
                case "get_schema" -> {
                    WireModels.V1GetNamespaceSchemaResponse r = client.nativeNamespace(target).getSchema(callOpts);
                    List<String> ids = new ArrayList<>();
                    if (r.schema != null && r.schema.fields != null) {
                        ids.addAll(r.schema.fields.keySet());
                        Collections.sort(ids);
                    }
                    return new OpOutcome(ConfResult.withIds(ids), null);
                }
                case "upsert" -> {
                    List<WireModels.V1Document> docs = parseDocuments(argsNode.get("documents"));
                    WireModels.V1IndexDocumentsResponse r = client.nativeNamespace(target).upsert(docs, callOpts);
                    ConfResult res = new ConfResult();
                    res.indexed = r.indexedCount;
                    return new OpOutcome(res, null);
                }
                case "merge" -> {
                    List<WireModels.V1Document> docs = parseDocuments(argsNode.get("documents"));
                    WireModels.V1ReplaceDocumentsResponse r = client.nativeNamespace(target).merge(docs, callOpts);
                    ConfResult res = new ConfResult();
                    res.indexed = r.indexedCount;
                    return new OpOutcome(res, null);
                }
                case "exists" -> {
                    List<String> ids = MAPPER.convertValue(argsNode.get("ids"), new TypeReference<List<String>>() {});
                    WireModels.V1ExistsResponse r = client.nativeNamespace(target).exists(ids, callOpts);
                    return new OpOutcome(ConfResult.withIds(r.existing != null ? r.existing : List.of()), null);
                }
                case "search" -> {
                    WireModels.KoshaServiceSearchBody req =
                            MAPPER.treeToValue(argsNode.get("body"), WireModels.KoshaServiceSearchBody.class);
                    WireModels.V1SearchResponse r = client.nativeNamespace(target).search(req, callOpts);
                    List<String> ids = new ArrayList<>();
                    if (r.results != null) {
                        for (WireModels.V1ScoredDocument h : r.results) {
                            ids.add(h.docId != null ? h.docId : "");
                        }
                    }
                    ConfResult res = ConfResult.withIds(ids);
                    res.totalHits = r.totalHits;
                    return new OpOutcome(res, null);
                }
                case "search_all" -> {
                    WireModels.KoshaServiceSearchBody req =
                            MAPPER.treeToValue(argsNode.get("body"), WireModels.KoshaServiceSearchBody.class);
                    int pageSize = argsNode.has("page_size") ? argsNode.get("page_size").asInt() : 0;
                    List<String> ids = new ArrayList<>();
                    for (WireModels.V1ScoredDocument h : client.nativeNamespace(target).searchAll(req, pageSize, callOpts)) {
                        ids.add(h.docId != null ? h.docId : "");
                    }
                    return new OpOutcome(ConfResult.withIds(ids), null);
                }
                case "bulk_index" -> {
                    List<WireModels.V1Document> docs = parseDocuments(argsNode.get("documents"));
                    BulkOptions.Builder bo = BulkOptions.builder();
                    if (argsNode.has("max_docs_per_batch")) {
                        bo.maxDocsPerBatch(argsNode.get("max_docs_per_batch").asInt());
                    }
                    if (argsNode.has("max_bytes_per_batch")) {
                        bo.maxBytesPerBatch(argsNode.get("max_bytes_per_batch").asInt());
                    }
                    if (argsNode.has("concurrency")) {
                        bo.concurrency(argsNode.get("concurrency").asInt());
                    }
                    if (argsNode.has("on_error") && "continue".equals(argsNode.get("on_error").asText())) {
                        bo.onError(BulkOptions.OnError.CONTINUE);
                    }
                    try {
                        BulkResult r = client.nativeNamespace(target).bulkIndex(docs, bo.build(), callOpts);
                        return new OpOutcome(toConfBulkResult(r), null);
                    } catch (BulkException be) {
                        return new OpOutcome(toConfBulkResult(be.result()), be);
                    }
                }
                case "delete_by_query" -> {
                    WireModels.KoshaServiceDeleteByQueryBody req =
                            MAPPER.treeToValue(argsNode.get("body"), WireModels.KoshaServiceDeleteByQueryBody.class);
                    WireModels.V1DeleteByQueryResponse r = client.nativeNamespace(target).deleteByQuery(req, callOpts);
                    ConfResult res = new ConfResult();
                    res.count = r.deleted;
                    return new OpOutcome(res, null);
                }
                case "flush" -> {
                    client.nativeNamespace(target).flush(callOpts);
                    return new OpOutcome(new ConfResult(), null);
                }
                case "stats" -> {
                    WireModels.V1GetStatsResponse r = client.nativeNamespace(target).stats(callOpts);
                    ConfResult res = new ConfResult();
                    res.count = r.documents;
                    return new OpOutcome(res, null);
                }
                case "raw_request" -> {
                    String method = argsNode.has("method") ? argsNode.get("method").asText() : "GET";
                    String path = argsNode.has("path") ? argsNode.get("path").asText() : "/";
                    Object body = (argsNode.has("body") && !argsNode.get("body").isNull())
                            ? MAPPER.convertValue(argsNode.get("body"), Object.class)
                            : null;
                    client.requestEmpty(method, path, body, callOpts);
                    return new OpOutcome(new ConfResult(), null);
                }
                default -> throw new IllegalArgumentException("unknown conformance op \"" + op + "\"");
            }
        } catch (KoshaException ke) {
            return new OpOutcome(new ConfResult(), ke);
        }
    }

    private static ConfResult toConfBulkResult(BulkResult r) {
        ConfResult res = new ConfResult();
        res.indexed = r.indexed();
        res.batches = (long) r.batches();
        List<String> failed = new ArrayList<>();
        for (BulkFailure f : r.failures()) {
            failed.addAll(f.ids());
        }
        res.failedIds = failed;
        return res;
    }

    private static @Nullable String checkMatcher(
            String name,
            JsonNode expected,
            OpOutcome out,
            long elapsedMs,
            HttpClient controlHttp,
            String confControl,
            String key,
            String tag) throws Exception {
        ConfResult res = out.result;
        return switch (name) {
            case "ok" -> null;
            case "ids" -> {
                List<String> wantIds;
                if (expected.isObject() && expected.has("generate")) {
                    wantIds = generateDocs(expected.get("generate")).stream().map(d -> d.id).toList();
                } else {
                    wantIds = MAPPER.convertValue(expected, new TypeReference<List<String>>() {});
                }
                yield res.ids.equals(wantIds) ? null : "got " + res.ids + ", want " + wantIds;
            }
            case "ids_unordered" -> {
                List<String> wantIds = sorted(MAPPER.convertValue(expected, new TypeReference<List<String>>() {}));
                List<String> gotIds = sorted(res.ids);
                yield gotIds.equals(wantIds) ? null : "got " + gotIds + ", want " + wantIds;
            }
            case "ids_include" -> {
                List<String> wantIds = MAPPER.convertValue(expected, new TypeReference<List<String>>() {});
                List<String> missing = wantIds.stream().filter(id -> !res.ids.contains(id)).toList();
                yield missing.isEmpty() ? null : "missing " + missing + " in " + res.ids;
            }
            case "total_hits" -> checkLong(res.totalHits, expected);
            case "count" -> checkLong(res.count, expected);
            case "indexed" -> checkLong(res.indexed, expected);
            case "batches" -> checkLong(res.batches, expected);
            case "unique" -> {
                Set<String> seen = new HashSet<>();
                String dup = null;
                for (String id : res.ids) {
                    if (!seen.add(id)) {
                        dup = id;
                        break;
                    }
                }
                yield dup == null ? null : "duplicate id \"" + dup + "\"";
            }
            case "failed_ids" -> {
                List<String> wantIds = sorted(MAPPER.convertValue(expected, new TypeReference<List<String>>() {}));
                List<String> gotIds = sorted(res.failedIds);
                yield gotIds.equals(wantIds) ? null : "got " + gotIds + ", want " + wantIds;
            }
            case "error" -> checkError(expected, out.error);
            case "attempts", "attempts_min" -> {
                JsonNode log = controlCall(controlHttp, confControl, "GET", "/log?case=" + key, null);
                long n = 0;
                JsonNode reqs = log.get("requests");
                if (reqs != null && reqs.isArray()) {
                    for (JsonNode r : reqs) {
                        JsonNode st = r.get("step");
                        if (st != null && st.isTextual() && (key + "#" + st.asText()).equals(tag)) {
                            n++;
                        }
                    }
                }
                long wantN = expected.asLong();
                if ("attempts".equals(name)) {
                    yield n == wantN ? null : "attempts got " + n + ", want " + wantN;
                } else {
                    yield n >= wantN ? null : "attempts " + n + " < " + wantN;
                }
            }
            case "min_elapsed_ms" -> {
                long wantMs = expected.asLong();
                yield elapsedMs >= wantMs ? null : "elapsed " + elapsedMs + "ms < " + wantMs + "ms";
            }
            case "max_elapsed_ms" -> {
                long wantMs = expected.asLong();
                yield elapsedMs <= wantMs ? null : "elapsed " + elapsedMs + "ms > " + wantMs + "ms";
            }
            default -> "unknown matcher \"" + name + "\"";
        };
    }

    private static @Nullable String checkLong(@Nullable Long got, JsonNode expected) {
        long want = expected.asLong();
        if (got == null) {
            return "got null, want " + want;
        }
        return got == want ? null : "got " + got + ", want " + want;
    }

    private static @Nullable String checkError(JsonNode expected, @Nullable KoshaException err) {
        if (err == null) {
            return "expected an error, the call succeeded";
        }
        if (expected.has("kind") && !err.kind().equals(expected.get("kind").asText())) {
            return "error kind " + err.kind() + " (" + err + ")";
        }
        if (expected.has("status") && err.status() != expected.get("status").asInt()) {
            return "status " + err.status() + ", want " + expected.get("status").asInt() + " (" + err + ")";
        }
        if (expected.has("code") && !err.code().equals(expected.get("code").asText())) {
            return "code \"" + err.code() + "\", want \"" + expected.get("code").asText() + "\" (" + err + ")";
        }
        if (expected.has("retryable") && err.retryable() != expected.get("retryable").asBoolean()) {
            return "retryable " + err.retryable() + ", want " + expected.get("retryable").asBoolean() + " (" + err + ")";
        }
        if (expected.has("has_request_id")) {
            boolean gotRid = !err.requestId().isEmpty();
            boolean wantRid = expected.get("has_request_id").asBoolean();
            if (gotRid != wantRid) {
                return "has_request_id " + gotRid + ", want " + wantRid + " (" + err + ")";
            }
        }
        if (expected.has("retry_after_ms")) {
            long gotRa = err.retryAfterMs() == null ? 0L : err.retryAfterMs();
            long wantRa = expected.get("retry_after_ms").asLong();
            if (gotRa != wantRa) {
                return "retry_after_ms " + gotRa + ", want " + wantRa + " (" + err + ")";
            }
        }
        return null;
    }

    private static JsonNode controlCall(
            HttpClient http,
            String controlUrl,
            String method,
            String path,
            @Nullable Object body) throws IOException, InterruptedException {
        String base = controlUrl.endsWith("/") ? controlUrl.substring(0, controlUrl.length() - 1) : controlUrl;
        HttpRequest.Builder req = HttpRequest.newBuilder(URI.create(base + path))
                .version(HttpClient.Version.HTTP_1_1)
                .timeout(Duration.ofSeconds(10));
        if (body != null) {
            req.header("Content-Type", "application/json");
            req.method(method, HttpRequest.BodyPublishers.ofByteArray(MAPPER.writeValueAsBytes(body)));
        } else {
            req.method(method, HttpRequest.BodyPublishers.noBody());
        }
        HttpResponse<String> resp = http.send(req.build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, resp.statusCode(), "faultproxy " + method + " " + path + " returned " + resp.statusCode());
        if (resp.body() == null || resp.body().isBlank()) {
            return MAPPER.nullNode();
        }
        return MAPPER.readTree(resp.body());
    }

    static String renderTemplate(String tmpl, int i) {
        Matcher m = TEMPLATE_RE.matcher(tmpl);
        StringBuilder sb = new StringBuilder();
        while (m.find()) {
            int n = i;
            if (m.group(1) != null) {
                int mod = Integer.parseInt(m.group(1));
                n = i % mod;
            }
            String s = Integer.toString(n);
            if (m.group(2) != null) {
                int width = Integer.parseInt(m.group(2));
                if (s.length() < width) {
                    s = "0".repeat(width - s.length()) + s;
                }
            }
            m.appendReplacement(sb, Matcher.quoteReplacement(s));
        }
        m.appendTail(sb);
        return sb.toString();
    }

    private static List<WireModels.V1Document> generateDocs(JsonNode spec) {
        int count = spec.get("count").asInt();
        String idTmpl = spec.get("id").asText();
        JsonNode fieldsObj = spec.get("fields");
        List<String> fieldNames = new ArrayList<>();
        if (fieldsObj != null && fieldsObj.isObject()) {
            fieldsObj.fieldNames().forEachRemaining(fieldNames::add);
            Collections.sort(fieldNames);
        }
        List<WireModels.V1Document> out = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            List<WireModels.V1Field> fields = new ArrayList<>(fieldNames.size());
            for (String fn : fieldNames) {
                JsonNode f = fieldsObj.get(fn);
                fields.add(new WireModels.V1Field()
                        .withName(fn)
                        .withFieldType(f.get("type").asText())
                        .withValue(renderTemplate(f.get("value").asText(), i)));
            }
            out.add(new WireModels.V1Document()
                    .withId(renderTemplate(idTmpl, i))
                    .withFields(fields));
        }
        return out;
    }

    private static List<WireModels.V1Document> parseDocuments(JsonNode node) throws Exception {
        if (node.isObject() && node.has("generate")) {
            return generateDocs(node.get("generate"));
        }
        return MAPPER.convertValue(node, new TypeReference<List<WireModels.V1Document>>() {});
    }

    private static JsonNode substitute(JsonNode node, String ns, String big) {
        if (node.isTextual()) {
            return TextNode.valueOf(node.asText().replace("$NS", ns).replace("$BIG", big));
        }
        if (node.isArray()) {
            ArrayNode out = MAPPER.createArrayNode();
            for (JsonNode child : node) {
                out.add(substitute(child, ns, big));
            }
            return out;
        }
        if (node.isObject()) {
            ObjectNode out = MAPPER.createObjectNode();
            Iterator<Map.Entry<String, JsonNode>> it = node.fields();
            while (it.hasNext()) {
                Map.Entry<String, JsonNode> e = it.next();
                out.set(e.getKey(), substitute(e.getValue(), ns, big));
            }
            return out;
        }
        return node;
    }

    private static List<String> sorted(List<String> list) {
        List<String> copy = new ArrayList<>(list);
        Collections.sort(copy);
        return copy;
    }
}
