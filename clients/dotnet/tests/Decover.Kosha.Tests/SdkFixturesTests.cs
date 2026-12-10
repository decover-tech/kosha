using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using Decover.Kosha.Generated;
using Xunit;

namespace Decover.Kosha.Tests;

public sealed class SdkFixturesTests
{
    private static readonly JsonSerializerOptions TestJsonOptions = new()
    {
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
    };

    private static string FindConformanceDir()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir != null)
        {
            var candidate = Path.Combine(dir.FullName, "clients", "conformance");
            if (Directory.Exists(candidate))
            {
                return candidate;
            }
            var sibling = Path.Combine(dir.FullName, "conformance");
            if (Directory.Exists(sibling) && File.Exists(Path.Combine(sibling, "case.schema.json")))
            {
                return sibling;
            }
            dir = dir.Parent;
        }
        throw new DirectoryNotFoundException("Could not locate clients/conformance directory.");
    }

    private static JsonNode? ParseCanonical(string json) => JsonNode.Parse(json);

    private static void AssertJsonEqual(JsonNode? expected, JsonNode? actual, string context)
    {
        using var expDoc = JsonDocument.Parse(expected?.ToJsonString(TestJsonOptions) ?? "null");
        using var actDoc = JsonDocument.Parse(actual?.ToJsonString(TestJsonOptions) ?? "null");
        Assert.True(
            JsonElementEquals(expDoc.RootElement, actDoc.RootElement),
            $"{context}\nExpected: {expected?.ToJsonString(TestJsonOptions)}\nActual:   {actual?.ToJsonString(TestJsonOptions)}");
    }

    private static bool JsonElementEquals(JsonElement a, JsonElement b)
    {
        if (a.ValueKind != b.ValueKind)
        {
            return false;
        }
        switch (a.ValueKind)
        {
            case JsonValueKind.Null:
            case JsonValueKind.Undefined:
            case JsonValueKind.True:
            case JsonValueKind.False:
                return true;
            case JsonValueKind.String:
                return string.Equals(a.GetString(), b.GetString(), StringComparison.Ordinal);
            case JsonValueKind.Number:
                if (a.TryGetInt64(out var la) && b.TryGetInt64(out var lb))
                {
                    return la == lb;
                }
                return Math.Abs(a.GetDouble() - b.GetDouble()) <= 1e-12;
            case JsonValueKind.Array:
            {
                if (a.GetArrayLength() != b.GetArrayLength())
                {
                    return false;
                }
                using var ea = a.EnumerateArray();
                using var eb = b.EnumerateArray();
                while (ea.MoveNext() && eb.MoveNext())
                {
                    if (!JsonElementEquals(ea.Current, eb.Current))
                    {
                        return false;
                    }
                }
                return true;
            }
            case JsonValueKind.Object:
            {
                var propsA = a.EnumerateObject().ToDictionary(p => p.Name, p => p.Value, StringComparer.Ordinal);
                var propsB = b.EnumerateObject().ToDictionary(p => p.Name, p => p.Value, StringComparer.Ordinal);
                if (propsA.Count != propsB.Count)
                {
                    return false;
                }
                foreach (var kv in propsA)
                {
                    if (!propsB.TryGetValue(kv.Key, out var vb) || !JsonElementEquals(kv.Value, vb))
                    {
                        return false;
                    }
                }
                return true;
            }
            default:
                return false;
        }
    }

    // ── Shared SDK contract fixtures (documents.json & results.json) ────────

    [Fact]
    public void SharedDocumentFixtures()
    {
        var path = Path.Combine(FindConformanceDir(), "sdk", "documents.json");
        using var doc = JsonDocument.Parse(File.ReadAllText(path));
        var root = doc.RootElement;

        var encodeCount = 0;
        foreach (var tc in root.GetProperty("encode").EnumerateArray())
        {
            encodeCount++;
            var name = tc.GetProperty("name").GetString()!;
            var typesMap = new Dictionary<string, string>(StringComparer.Ordinal);
            if (tc.TryGetProperty("types", out var typesEl) && typesEl.ValueKind == JsonValueKind.Object)
            {
                foreach (var p in typesEl.EnumerateObject())
                {
                    typesMap[p.Name] = p.Value.GetString()!;
                }
            }
            var partial = tc.TryGetProperty("partial", out var partEl) && partEl.GetBoolean();
            var normalizedTypes = Documents.NormalizeTypes(typesMap);
            var inputDoc = JsonObjectToDict(tc.GetProperty("document"));

            var wire = Documents.EncodeDocument(inputDoc, normalizedTypes, partial);
            var got = wire.Fields
                .Select(f => new[] { f.Name, f.FieldType, f.Value })
                .OrderBy(a => a[0], StringComparer.Ordinal)
                .ToList();

            var want = tc.GetProperty("fields").EnumerateArray()
                .Select(arr => arr.EnumerateArray().Select(x => x.GetString()!).ToArray())
                .OrderBy(a => a[0], StringComparer.Ordinal)
                .ToList();

            Assert.Equal(want.Count, got.Count);
            for (var i = 0; i < want.Count; i++)
            {
                Assert.True(
                    want[i].SequenceEqual(got[i]),
                    $"encode fixture \"{name}\" field {i}: want [{string.Join(", ", want[i])}], got [{string.Join(", ", got[i])}]");
            }
        }
        Assert.True(encodeCount >= 12);

        var errCount = 0;
        foreach (var tc in root.GetProperty("encode_errors").EnumerateArray())
        {
            errCount++;
            var name = tc.GetProperty("name").GetString()!;
            var typesMap = new Dictionary<string, string>(StringComparer.Ordinal);
            if (tc.TryGetProperty("types", out var typesEl) && typesEl.ValueKind == JsonValueKind.Object)
            {
                foreach (var p in typesEl.EnumerateObject())
                {
                    typesMap[p.Name] = p.Value.GetString()!;
                }
            }
            var partial = tc.TryGetProperty("partial", out var partEl) && partEl.GetBoolean();
            var inputDoc = JsonObjectToDict(tc.GetProperty("document"));

            var ex = Assert.Throws<KoshaConfigException>(() =>
            {
                var normalizedTypes = Documents.NormalizeTypes(typesMap);
                Documents.EncodeDocument(inputDoc, normalizedTypes, partial);
            });
            Assert.Equal("config", ex.ErrorKind);
            Assert.False(string.IsNullOrEmpty(name));
        }
        Assert.True(errCount >= 8);

        var decodeCount = 0;
        foreach (var tc in root.GetProperty("decode").EnumerateArray())
        {
            decodeCount++;
            var name = tc.GetProperty("name").GetString()!;
            var docId = tc.GetProperty("doc_id").GetString()!;
            var fields = tc.GetProperty("fields").EnumerateArray()
                .Select(arr =>
                {
                    var items = arr.EnumerateArray().Select(x => x.GetString()!).ToArray();
                    return new V1Field { Name = items[0], FieldType = items[1], Value = items[2] };
                })
                .ToList();

            var decoded = Documents.DecodeFields(docId, fields);
            var gotJson = JsonSerializer.Serialize(decoded, TestJsonOptions);
            var wantJson = tc.GetProperty("document").GetRawText();
            AssertJsonEqual(ParseCanonical(wantJson), ParseCanonical(gotJson), $"decode fixture \"{name}\"");
        }
        Assert.True(decodeCount >= 1);
    }

    [Fact]
    public void SharedResultFixtures()
    {
        var path = Path.Combine(FindConformanceDir(), "sdk", "results.json");
        using var doc = JsonDocument.Parse(File.ReadAllText(path));

        var count = 0;
        foreach (var tc in doc.RootElement.GetProperty("cases").EnumerateArray())
        {
            count++;
            var name = tc.GetProperty("name").GetString()!;
            var wireBytes = Encoding.UTF8.GetBytes(tc.GetProperty("wire").GetRawText());
            var result = Documents.DecodeSearch(wireBytes);

            var gotJson = JsonSerializer.Serialize(result, TestJsonOptions);
            var wantJson = tc.GetProperty("result").GetRawText();
            AssertJsonEqual(ParseCanonical(wantJson), ParseCanonical(gotJson), $"result fixture \"{name}\"");
        }
        Assert.True(count >= 2);
    }

    // ── .NET-specific document encoding (dates, culture, NaN/Inf, geo, multi-vector) ──

    [Fact]
    public void DocumentEncodingHandlesDotNetTypesAndInvariantCulture()
    {
        var prevCulture = CultureInfo.CurrentCulture;
        try
        {
            // German locale uses ',' as decimal separator; SDK MUST still format with '.'!
            CultureInfo.CurrentCulture = new CultureInfo("de-DE");

            var doc = new Dictionary<string, object?>
            {
                ["id"] = 42,
                ["dt"] = new DateTime(2024, 1, 2, 3, 4, 5, DateTimeKind.Utc),
                ["dto"] = new DateTimeOffset(2024, 6, 15, 12, 30, 0, TimeSpan.FromHours(2)),
                ["donly"] = new DateOnly(2024, 12, 31),
                ["whole_double"] = 2024.0,
                ["neg_zero"] = -0.0,
                ["frac_double"] = 9.5,
                ["dec_whole"] = 10.00m,
                ["dec_frac"] = 3.250m,
                ["vec"] = new double[] { 0.5, 1.0, 0.25, 0.0, 0.0, 0.0, 0.0, 1.0 },
                ["loc"] = new Dictionary<string, object?> { ["lat"] = 48.85, ["lon"] = 2.35 },
                ["mvec"] = new[] { new[] { 1.0, 2.0 }, new[] { 3.0, 4.0 } },
            };

            var types = Documents.NormalizeTypes(new Dictionary<string, string>
            {
                ["loc"] = "geo_point",
                ["mvec"] = "vector",
            });

            var wire = Documents.EncodeDocument(doc, types);
            var byName = wire.Fields.ToDictionary(f => f.Name, f => (f.FieldType, f.Value));

            Assert.Equal(("Keyword", "42"), byName["id"]);
            Assert.Equal(("Date", "2024-01-02T03:04:05Z"), byName["dt"]);
            Assert.Equal(("Date", "2024-06-15T10:30:00Z"), byName["dto"]);
            Assert.Equal(("Date", "2024-12-31"), byName["donly"]);
            Assert.Equal(("Float", "2024"), byName["whole_double"]);
            Assert.Equal(("Float", "0"), byName["neg_zero"]);
            Assert.Equal(("Float", "9.5"), byName["frac_double"]);
            Assert.Equal(("Float", "10"), byName["dec_whole"]);
            Assert.Equal(("Float", "3.25"), byName["dec_frac"]);
            Assert.Equal(("Vector", "[0.5,1,0.25,0,0,0,0,1]"), byName["vec"]);
            Assert.Equal(("GeoPoint", "{\"lat\":48.85,\"lon\":2.35}"), byName["loc"]);
            Assert.Equal(("Vector", "[[1,2],[3,4]]"), byName["mvec"]);
        }
        finally
        {
            CultureInfo.CurrentCulture = prevCulture;
        }
    }

    [Fact]
    public void DocumentEncodingRejectsNonFiniteAndUnsupportedValues()
    {
        Assert.Throws<KoshaConfigException>(() =>
            Documents.EncodeDocument(new Dictionary<string, object?> { ["id"] = "1", ["x"] = double.NaN }));
        Assert.Throws<KoshaConfigException>(() =>
            Documents.EncodeDocument(new Dictionary<string, object?> { ["id"] = "1", ["x"] = double.PositiveInfinity }));
        Assert.Throws<KoshaConfigException>(() =>
            Documents.EncodeDocument(new Dictionary<string, object?> { ["id"] = "1", ["x"] = float.NegativeInfinity }));
        Assert.Throws<KoshaConfigException>(() =>
            Documents.EncodeDocument(new Dictionary<string, object?> { ["id"] = "1", ["x"] = new double[] { 1, 2, double.NaN } }));
        Assert.Throws<KoshaConfigException>(() =>
            Documents.EncodeDocument(new Dictionary<string, object?> { ["id"] = "1", ["x"] = new object() }));
        Assert.Throws<KoshaConfigException>(() =>
            Documents.EncodeDocument(new Dictionary<string, object?> { ["id"] = 1.5, ["x"] = "a" }));
    }

    // ── Config validation & immutable Namespace handles ─────────────────────

    [Fact]
    public void ClientConfigValidationAndEnvFallback()
    {
        Assert.Throws<KoshaConfigException>(() => new KoshaClient(new KoshaClientOptions { BaseUrl = "", ApiKey = "" }));
        Assert.Throws<KoshaConfigException>(() => new KoshaClient(new KoshaClientOptions { BaseUrl = "http://localhost:8080", ApiKey = "" }));
        Assert.Throws<KoshaConfigException>(() => new KoshaClient(new KoshaClientOptions { BaseUrl = "ftp://example.com", ApiKey = "sk-test" }));
        Assert.Throws<KoshaConfigException>(() => new KoshaClient(new KoshaClientOptions { BaseUrl = "not-a-url", ApiKey = "sk-test" }));
        Assert.Throws<KoshaConfigException>(() => new KoshaClient(new KoshaClientOptions
        {
            BaseUrl = "http://localhost:8080",
            ApiKey = "sk-test",
            Timeout = TimeSpan.Zero,
        }));
        Assert.Throws<KoshaConfigException>(() => new KoshaClient(new KoshaClientOptions
        {
            BaseUrl = "http://localhost:8080",
            ApiKey = "sk-test",
            RetryPolicy = new RetryPolicy { MaxAttempts = 0 },
        }));

        var oldHost = Environment.GetEnvironmentVariable("KOSHA_HOST");
        var oldKey = Environment.GetEnvironmentVariable("KOSHA_API_KEY");
        try
        {
            Environment.SetEnvironmentVariable("KOSHA_HOST", "http://127.0.0.1:8080");
            Environment.SetEnvironmentVariable("KOSHA_API_KEY", "sk-env-key");

            using var fromEnv = KoshaClient.FromEnv();
            Assert.NotNull(fromEnv);

            // Explicit empty string beats env and triggers config error.
            Assert.Throws<KoshaConfigException>(() => new KoshaClient(new KoshaClientOptions { ApiKey = "" }));
        }
        finally
        {
            Environment.SetEnvironmentVariable("KOSHA_HOST", oldHost);
            Environment.SetEnvironmentVariable("KOSHA_API_KEY", oldKey);
        }
    }

    [Fact]
    public void NamespaceHandleIsImmutableAndMergesOptions()
    {
        using var client = new KoshaClient(new KoshaClientOptions
        {
            BaseUrl = "http://127.0.0.1:8080",
            ApiKey = "sk-test",
        });

        var ns1 = client.Namespace("demo", new NamespaceOptions
        {
            Types = new Dictionary<string, string> { ["status"] = "keyword" },
            Consistency = Consistency.Strong,
        });

        var ns2 = ns1.WithOptions(new NamespaceOptions
        {
            Types = new Dictionary<string, string> { ["count"] = "integer" },
            Consistency = Consistency.Eventual,
        });

        Assert.Equal("demo", ns1.Name);
        Assert.Single(ns1.Types);
        Assert.Equal(FieldType.Keyword, ns1.Types["status"]);
        Assert.Equal(Consistency.Strong, ns1.Consistency);

        Assert.Equal(2, ns2.Types.Count);
        Assert.Equal(FieldType.Keyword, ns2.Types["status"]);
        Assert.Equal(FieldType.Integer, ns2.Types["count"]);
        Assert.Equal(Consistency.Eventual, ns2.Consistency);

        Assert.Throws<KoshaConfigException>(() => client.Namespace(""));
        Assert.Throws<KoshaConfigException>(() => client.Namespace("demo", new NamespaceOptions
        {
            Types = new Dictionary<string, string> { ["x"] = "invalid_type" },
        }));
    }

    // ── Idempotency table & Retry-After parsing ─────────────────────────────

    [Fact]
    public void IdempotencyTableMatchesContract()
    {
        Assert.True(RetryPolicy.IsIdempotent("GET", "/v1/namespaces"));
        Assert.True(RetryPolicy.IsIdempotent("HEAD", "/v1/whoami"));
        Assert.True(RetryPolicy.IsIdempotent("DELETE", "/v1/namespaces/demo"));
        Assert.False(RetryPolicy.IsIdempotent("DELETE", "/v1/namespaces/demo/branch"));
        Assert.True(RetryPolicy.IsIdempotent("POST", "/v1/namespaces/demo/search"));
        Assert.True(RetryPolicy.IsIdempotent("POST", "/v1/namespaces/demo/search?debug=1"));
        Assert.True(RetryPolicy.IsIdempotent("POST", "/v1/namespaces/demo/exists"));
        Assert.True(RetryPolicy.IsIdempotent("POST", "/v1/namespaces/demo/documents"));
        Assert.True(RetryPolicy.IsIdempotent("POST", "/v1/namespaces/demo/replace"));
        Assert.True(RetryPolicy.IsIdempotent("POST", "/v1/namespaces/demo/delete"));
        Assert.True(RetryPolicy.IsIdempotent("POST", "/v1/namespaces/demo/flush"));
        Assert.False(RetryPolicy.IsIdempotent("POST", "/v1/namespaces"));
        Assert.False(RetryPolicy.IsIdempotent("POST", "/v1/namespaces/demo/schema"));
        Assert.False(RetryPolicy.IsIdempotent("POST", "/v1/namespaces/demo/branch"));
        Assert.False(RetryPolicy.IsIdempotent("POST", "/v1/namespaces/demo/shards"));
        Assert.False(RetryPolicy.IsIdempotent("POST", "/v1/unknown/route"));
    }

    [Fact]
    public void RetryAfterParsingSupportsDeltaSecondsAndHttpDates()
    {
        var now = new DateTimeOffset(2026, 12, 10, 12, 0, 0, TimeSpan.Zero);
        Assert.Equal(TimeSpan.FromSeconds(5), RetryPolicy.ParseRetryAfter("5", now));
        Assert.Equal(TimeSpan.Zero, RetryPolicy.ParseRetryAfter("0", now));
        Assert.Equal(TimeSpan.FromSeconds(30), RetryPolicy.ParseRetryAfter("Thu, 10 Dec 2026 12:00:30 GMT", now));
        Assert.Equal(TimeSpan.Zero, RetryPolicy.ParseRetryAfter("Thu, 10 Dec 2026 11:59:00 GMT", now));
        Assert.Null(RetryPolicy.ParseRetryAfter("1.5", now));
        Assert.Null(RetryPolicy.ParseRetryAfter("", now));
        Assert.Null(RetryPolicy.ParseRetryAfter(null, now));
    }

    // ── Filters, aggregations, NormalizeFilter, and SearchBody ──────────────

    [Fact]
    public void FilterAndAggregationBuildersAndNormalizeFilter()
    {
        AssertJsonEqual(
            ParseCanonical("""{"term":{"status":"open"}}"""),
            ParseCanonical(JsonSerializer.Serialize(F.Eq("status", "open"), TestJsonOptions)),
            "F.Eq string");
        AssertJsonEqual(
            ParseCanonical("""{"term":{"year":"2024"}}"""),
            ParseCanonical(JsonSerializer.Serialize(F.Eq("year", 2024), TestJsonOptions)),
            "F.Eq int");
        AssertJsonEqual(
            ParseCanonical("""{"term":{"active":"true"}}"""),
            ParseCanonical(JsonSerializer.Serialize(F.Eq("active", true), TestJsonOptions)),
            "F.Eq bool");
        AssertJsonEqual(
            ParseCanonical("""{"terms":{"tag":["a","b"]}}"""),
            ParseCanonical(JsonSerializer.Serialize(F.AnyOf("tag", new[] { "a", "b" }), TestJsonOptions)),
            "F.AnyOf");
        AssertJsonEqual(
            ParseCanonical("""{"range":{"year":{"gte":"2020","lt":"2025"}}}"""),
            ParseCanonical(JsonSerializer.Serialize(F.Range("year", new RangeBounds { Gte = 2020, Lt = 2025 }), TestJsonOptions)),
            "F.Range");
        AssertJsonEqual(
            ParseCanonical("""{"prefix":{"id":"doc-"}}"""),
            ParseCanonical(JsonSerializer.Serialize(F.Prefix("id", "doc-"), TestJsonOptions)),
            "F.Prefix");
        AssertJsonEqual(
            ParseCanonical("""{"exists":{"field":"title"}}"""),
            ParseCanonical(JsonSerializer.Serialize(F.Exists("title"), TestJsonOptions)),
            "F.Exists");
        AssertJsonEqual(
            ParseCanonical("""{"bool":{"must_not":[{"exists":{"field":"title"}}]}}"""),
            ParseCanonical(JsonSerializer.Serialize(F.Missing("title"), TestJsonOptions)),
            "F.Missing");
        AssertJsonEqual(
            ParseCanonical("""{"bool":{"must":[{"term":{"a":"1"}},{"term":{"b":"2"}}]}}"""),
            ParseCanonical(JsonSerializer.Serialize(F.AllOf(F.Eq("a", 1), F.Eq("b", 2)), TestJsonOptions)),
            "F.AllOf");
        AssertJsonEqual(
            ParseCanonical("""{"bool":{"should":[{"term":{"a":"1"}},{"term":{"b":"2"}}],"minimum_should_match":1}}"""),
            ParseCanonical(JsonSerializer.Serialize(F.Either(F.Eq("a", 1), F.Eq("b", 2)), TestJsonOptions)),
            "F.Either");
        AssertJsonEqual(
            ParseCanonical("""{"bool":{"must_not":[{"term":{"a":"1"}}]}}"""),
            ParseCanonical(JsonSerializer.Serialize(F.Not(F.Eq("a", 1)), TestJsonOptions)),
            "F.Not");
        AssertJsonEqual(
            ParseCanonical("""{"geo_distance":{"distance":"5km","loc":{"lat":48.85,"lon":2.35}}}"""),
            ParseCanonical(JsonSerializer.Serialize(F.GeoDistance("loc", 48.85, 2.35, "5km"), TestJsonOptions)),
            "F.GeoDistance");

        var sub = new Dictionary<string, Dictionary<string, object?>>
        {
            ["avg_price"] = F.Metric("avg", "price"),
        };
        AssertJsonEqual(
            ParseCanonical("""{"terms":{"field":"status","size":10},"aggs":{"avg_price":{"avg":{"field":"price"}}}}"""),
            ParseCanonical(JsonSerializer.Serialize(F.Terms("status", 10, sub), TestJsonOptions)),
            "F.Terms");
        AssertJsonEqual(
            ParseCanonical("""{"histogram":{"field":"price","interval":25}}"""),
            ParseCanonical(JsonSerializer.Serialize(F.Histogram("price", 25), TestJsonOptions)),
            "F.Histogram");
        AssertJsonEqual(
            ParseCanonical("""{"date_histogram":{"field":"created_at","calendar_interval":"month","time_zone":"UTC"}}"""),
            ParseCanonical(JsonSerializer.Serialize(F.DateHistogram("created_at", calendarInterval: "month", timeZone: "UTC"), TestJsonOptions)),
            "F.DateHistogram");

        // F.NormalizeFilter converts numbers/bools/dates inside hand-written filter clauses to strings.
        var rawFilter = new Dictionary<string, object?>
        {
            ["bool"] = new Dictionary<string, object?>
            {
                ["must"] = new object[]
                {
                    new Dictionary<string, object?> { ["term"] = new Dictionary<string, object?> { ["year"] = 2024 } },
                    new Dictionary<string, object?> { ["terms"] = new Dictionary<string, object?> { ["flag"] = new object[] { true, false } } },
                    new Dictionary<string, object?>
                    {
                        ["range"] = new Dictionary<string, object?>
                        {
                            ["at"] = new Dictionary<string, object?>
                            {
                                ["gte"] = new DateOnly(2024, 1, 1),
                                ["lt"] = 2025.0,
                            },
                        },
                    },
                },
            },
        };
        var normalized = F.NormalizeFilter(rawFilter);
        AssertJsonEqual(
            ParseCanonical("""{"bool":{"must":[{"term":{"year":"2024"}},{"terms":{"flag":["true","false"]}},{"range":{"at":{"gte":"2024-01-01","lt":"2025"}}}]}}"""),
            ParseCanonical(JsonSerializer.Serialize(normalized, TestJsonOptions)),
            "F.NormalizeFilter");

        // Validation errors.
        Assert.Throws<KoshaConfigException>(() => F.DateHistogram("at"));
        Assert.Throws<KoshaConfigException>(() => F.DateHistogram("at", fixedInterval: "1d", calendarInterval: "day"));
        Assert.Throws<KoshaConfigException>(() => F.Metric("median", "price"));
        Assert.Throws<KoshaConfigException>(() => F.Range("year", new RangeBounds()));
        Assert.Throws<KoshaConfigException>(() => F.AnyOf("tag", Array.Empty<string>()));
    }

    [Fact]
    public void SearchBodyAndNaturalLanguageSchema()
    {
        var schema = KoshaSchemas.NaturalLanguage();
        Assert.Equal(new[] { "standard", "stop", "stem" }, schema.DefaultAnalyzer);
        Assert.Equal("or", schema.DefaultOperator);

        var body = KoshaNamespace.BuildSearchBody("dark mode", new SearchOptions
        {
            Limit = 5,
            Sort = new[] { "-year", "id" },
            Highlight = new[] { "text" },
            HighlightTags = ("<mark>", "</mark>"),
            Operator = QueryOperator.Or,
            Consistency = Consistency.Eventual,
            ExactTotal = true,
            Timings = true,
        });

        AssertJsonEqual(
            ParseCanonical("""
            {
              "query_text": "dark mode",
              "max_results": 5,
              "sort": [{"year":{"order":"desc"}},{"id":{"order":"asc"}}],
              "highlight": {"fields":{"text":{}},"pre_tags":["<mark>"],"post_tags":["</mark>"]},
              "operator": "or",
              "consistency": "eventual",
              "exact_total_hits": true,
              "timings": true
            }
            """),
            ParseCanonical(JsonSerializer.Serialize(body, TestJsonOptions)),
            "BuildSearchBody");

        Assert.Throws<KoshaConfigException>(() => KoshaNamespace.BuildSearchBody("q", new SearchOptions
        {
            HighlightTags = ("<b>", "</b>"),
        }));
    }

    // ── Transport & Normative Retry Policy tests (mock HttpMessageHandler) ──

    [Fact]
    public async Task RetryPolicyRetries503HonorsRetryAfterMsAndReplaysExactBytes()
    {
        var calls = 0;
        var seenPayloads = new ConcurrentQueue<byte[]>();

        using var handler = new MockHandler(async (req, ct) =>
        {
            var n = Interlocked.Increment(ref calls);
            if (req.Content != null)
            {
                seenPayloads.Enqueue(await req.Content.ReadAsByteArrayAsync(ct));
            }
            Assert.Equal("Bearer sk-test", req.Headers.Authorization?.ToString());
            if (n == 1)
            {
                var resp = JsonResp(HttpStatusCode.ServiceUnavailable,
                    """{"code":"unavailable","error":"busy","retryable":true,"retry_after_ms":10}""");
                resp.Headers.TryAddWithoutValidation("X-Request-Id", "req-1");
                return resp;
            }
            return JsonResp(HttpStatusCode.OK, """{"results":[],"total_hits":0,"total_hits_relation":"eq"}""");
        });

        using var client = new KoshaClient(new KoshaClientOptions
        {
            BaseUrl = "http://mock.kosha.local",
            ApiKey = "sk-test",
            HttpMessageHandler = handler,
            RetryPolicy = new RetryPolicy { MaxAttempts = 3, BaseDelay = TimeSpan.FromMilliseconds(5) },
        });

        var res = await client.Namespace("demo").SearchAsync("hello");
        Assert.Equal(2, calls);
        Assert.Empty(res.Hits);
        Assert.Equal(2, seenPayloads.Count);
        var payloads = seenPayloads.ToArray();
        Assert.Equal(payloads[0], payloads[1]);
    }

    [Fact]
    public async Task RetryBodyRetryableFalseWinsOver429Status()
    {
        var calls = 0;
        using var handler = new MockHandler((_, _) =>
        {
            Interlocked.Increment(ref calls);
            return Task.FromResult(JsonResp((HttpStatusCode)429,
                """{"code":"namespace_quota_exceeded","error":"quota","retryable":false,"request_id":"req-q"}"""));
        });

        using var client = new KoshaClient(new KoshaClientOptions
        {
            BaseUrl = "http://mock.kosha.local",
            ApiKey = "sk-test",
            HttpMessageHandler = handler,
        });

        var ex = await Assert.ThrowsAsync<KoshaException>(() => client.Namespace("demo").SearchAsync("x"));
        Assert.Equal(429, ex.Status);
        Assert.Equal("namespace_quota_exceeded", ex.Code);
        Assert.False(ex.Retryable);
        Assert.Equal("req-q", ex.RequestId);
        Assert.Equal(1, ex.Attempts);
        Assert.Equal(1, calls);
    }

    [Fact]
    public async Task RetryGivesUpImmediatelyWhenRetryAfterExceedsMaxOrBudget()
    {
        var calls = 0;
        using var handler = new MockHandler((_, _) =>
        {
            Interlocked.Increment(ref calls);
            var resp = JsonResp((HttpStatusCode)429,
                """{"code":"tenant_qps_exceeded","error":"slow down","retryable":true,"retry_after_ms":60000}""");
            resp.Headers.TryAddWithoutValidation("X-Request-Id", "req-429");
            return Task.FromResult(resp);
        });

        using var client = new KoshaClient(new KoshaClientOptions
        {
            BaseUrl = "http://mock.kosha.local",
            ApiKey = "sk-test",
            HttpMessageHandler = handler,
            RetryPolicy = new RetryPolicy
            {
                MaxAttempts = 3,
                MaxRetryAfter = TimeSpan.FromSeconds(1),
            },
        });

        var sw = System.Diagnostics.Stopwatch.StartNew();
        var ex = await Assert.ThrowsAsync<KoshaException>(() => client.WhoAmIAsync());
        sw.Stop();

        Assert.True(ex.IsRateLimited);
        Assert.Equal(60000, ex.RetryAfterMs);
        Assert.Equal("req-429", ex.RequestId);
        Assert.Equal(1, ex.Attempts);
        Assert.Equal(1, calls);
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(1));

        // TotalBudget pre-sleep abort.
        calls = 0;
        using var budgetHandler = new MockHandler((_, _) =>
        {
            Interlocked.Increment(ref calls);
            return Task.FromResult(JsonResp(HttpStatusCode.ServiceUnavailable,
                """{"code":"unavailable","error":"busy","retryable":true,"retry_after_ms":1000}"""));
        });
        using var budgetClient = new KoshaClient(new KoshaClientOptions
        {
            BaseUrl = "http://mock.kosha.local",
            ApiKey = "sk-test",
            HttpMessageHandler = budgetHandler,
            RetryPolicy = new RetryPolicy
            {
                MaxAttempts = 3,
                TotalBudget = TimeSpan.FromMilliseconds(200),
            },
        });

        var sw2 = System.Diagnostics.Stopwatch.StartNew();
        var ex2 = await Assert.ThrowsAsync<KoshaException>(() => budgetClient.ListNamespacesAsync());
        sw2.Stop();
        Assert.Equal(503, ex2.Status);
        Assert.Equal(1, ex2.Attempts);
        Assert.Equal(1, calls);
        Assert.True(sw2.Elapsed < TimeSpan.FromMilliseconds(500));
    }

    [Fact]
    public async Task UnknownOutcomeOverridesRetryableAndRespectsIdempotencyAndOptIn()
    {
        var calls = 0;
        using var handler = new MockHandler((_, _) =>
        {
            Interlocked.Increment(ref calls);
            return Task.FromResult(JsonResp(HttpStatusCode.GatewayTimeout,
                """{"code":"upstream_error","error":"timeout","retryable":true,"details":{"outcome":"unknown"}}"""));
        });

        using var client = new KoshaClient(new KoshaClientOptions
        {
            BaseUrl = "http://mock.kosha.local",
            ApiKey = "sk-test",
            HttpMessageHandler = handler,
            RetryPolicy = new RetryPolicy { MaxAttempts = 3, BaseDelay = TimeSpan.FromMilliseconds(1) },
        });

        // POST /v1/namespaces is NOT idempotent -> 1 attempt even with retryable:true.
        var ex1 = await Assert.ThrowsAsync<KoshaException>(() => client.CreateNamespaceAsync("ns1"));
        Assert.Equal(1, ex1.Attempts);
        Assert.Equal(1, calls);

        // With RetryNonIdempotent = true -> retried up to MaxAttempts.
        calls = 0;
        var ex2 = await Assert.ThrowsAsync<KoshaException>(() =>
            client.CreateNamespaceAsync("ns1", callOptions: new CallOptions { RetryNonIdempotent = true }));
        Assert.Equal(3, ex2.Attempts);
        Assert.Equal(3, calls);

        // Idempotent POST /v1/namespaces/{ns}/flush with retryable:false + outcome:unknown IS retried.
        calls = 0;
        using var flushHandler = new MockHandler((_, _) =>
        {
            var n = Interlocked.Increment(ref calls);
            if (n == 1)
            {
                return Task.FromResult(JsonResp(HttpStatusCode.ServiceUnavailable,
                    """{"code":"unavailable","error":"forwarded","retryable":false,"details":{"outcome":"unknown"}}"""));
            }
            return Task.FromResult(JsonResp(HttpStatusCode.OK, """{"status":"ok"}"""));
        });
        using var flushClient = new KoshaClient(new KoshaClientOptions
        {
            BaseUrl = "http://mock.kosha.local",
            ApiKey = "sk-test",
            HttpMessageHandler = flushHandler,
            RetryPolicy = new RetryPolicy { MaxAttempts = 3, BaseDelay = TimeSpan.FromMilliseconds(1) },
        });
        await flushClient.Namespace("demo").FlushAsync();
        Assert.Equal(2, calls);
    }

    [Fact]
    public async Task Bare502And504OnlyRetryIdempotentAndConnectFailureRetriesAll()
    {
        var calls = 0;
        using var handler502 = new MockHandler((_, _) =>
        {
            Interlocked.Increment(ref calls);
            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.BadGateway)
            {
                Content = new StringContent("bad gateway"),
            });
        });
        using var client502 = new KoshaClient(new KoshaClientOptions
        {
            BaseUrl = "http://mock.kosha.local",
            ApiKey = "sk-test",
            HttpMessageHandler = handler502,
            RetryPolicy = new RetryPolicy { MaxAttempts = 3, BaseDelay = TimeSpan.FromMilliseconds(1) },
        });

        // Non-idempotent -> 1 attempt on bare 502.
        await Assert.ThrowsAsync<KoshaException>(() => client502.CreateNamespaceAsync("ns"));
        Assert.Equal(1, calls);

        // Idempotent -> 3 attempts on bare 502.
        calls = 0;
        await Assert.ThrowsAsync<KoshaException>(() => client502.ListNamespacesAsync());
        Assert.Equal(3, calls);

        // Connection refused (before write) -> retries even non-idempotent POST /v1/namespaces!
        calls = 0;
        using var connectHandler = new MockHandler((_, _) =>
        {
            var n = Interlocked.Increment(ref calls);
            if (n == 1)
            {
                throw new HttpRequestException(
                    HttpRequestError.ConnectionError,
                    "connection refused",
                    new SocketException((int)SocketError.ConnectionRefused));
            }
            return Task.FromResult(JsonResp(HttpStatusCode.OK, """{"id":"ns"}"""));
        });
        using var connectClient = new KoshaClient(new KoshaClientOptions
        {
            BaseUrl = "http://mock.kosha.local",
            ApiKey = "sk-test",
            HttpMessageHandler = connectHandler,
            RetryPolicy = new RetryPolicy { MaxAttempts = 3, BaseDelay = TimeSpan.FromMilliseconds(1) },
        });
        var created = await connectClient.CreateNamespaceAsync("ns");
        Assert.Equal("ns", created.Id);
        Assert.Equal(2, calls);
    }

    [Fact]
    public async Task PerAttemptTimeoutDistinguishesCallerCancellation()
    {
        var calls = 0;
        using var slowHandler = new MockHandler(async (_, ct) =>
        {
            var n = Interlocked.Increment(ref calls);
            if (n == 1)
            {
                await Task.Delay(TimeSpan.FromSeconds(5), ct);
            }
            return JsonResp(HttpStatusCode.OK, """{"results":[],"total_hits":0,"total_hits_relation":"eq"}""");
        });

        using var client = new KoshaClient(new KoshaClientOptions
        {
            BaseUrl = "http://mock.kosha.local",
            ApiKey = "sk-test",
            HttpMessageHandler = slowHandler,
            Timeout = TimeSpan.FromMilliseconds(80),
            RetryPolicy = new RetryPolicy { MaxAttempts = 3, BaseDelay = TimeSpan.FromMilliseconds(5) },
        });

        // Idempotent search times out once, then retries and succeeds.
        await client.Namespace("demo").SearchAsync("q");
        Assert.Equal(2, calls);

        // Non-idempotent create times out once and is NOT retried.
        calls = 0;
        var tex = await Assert.ThrowsAsync<KoshaTimeoutException>(() => client.CreateNamespaceAsync("ns"));
        Assert.Equal("transport", tex.ErrorKind);
        Assert.Equal(1, tex.Attempts);
        Assert.Equal(1, calls);

        // Caller cancellation is NEVER retried and throws OperationCanceledException.
        calls = 0;
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(30));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            client.Namespace("demo").SearchAsync("q", callOptions: new CallOptions { Timeout = TimeSpan.FromSeconds(5) }, cancellationToken: cts.Token));
        Assert.Equal(1, calls);
    }

    // ── Bulk ingestion tests (UTF-8 byte cap, dedup, in-flight barriers, failures) ──

    [Fact]
    public async Task BulkIndexUtf8ByteCapMatchesConformanceContract()
    {
        var batchByteLengths = new List<int>();
        var batchDocCounts = new List<int>();

        using var handler = new MockHandler(async (req, ct) =>
        {
            var bytes = await req.Content!.ReadAsByteArrayAsync(ct);
            batchByteLengths.Add(bytes.Length);
            using var doc = JsonDocument.Parse(bytes);
            var count = doc.RootElement.GetProperty("documents").GetArrayLength();
            batchDocCounts.Add(count);
            return JsonResp(HttpStatusCode.OK, $$"""{"indexed_count":{{count}}}""");
        });

        using var client = new KoshaClient(new KoshaClientOptions
        {
            BaseUrl = "http://mock.kosha.local",
            ApiKey = "sk-test",
            HttpMessageHandler = handler,
        });

        // Exact docs from bulk.byte_cap_body: 30 Japanese CJK docs of 255 UTF-8 bytes each.
        var docs = Enumerable.Range(0, 30).Select(i => new V1Document
        {
            Id = $"u{i:00}",
            Fields = new List<V1Field>
            {
                new()
                {
                    Name = "title",
                    FieldType = "Text",
                    Value = $"検索エンジンのテスト検索エンジンのテスト検索エンジンのテスト検索エンジンのテスト検索エンジンのテスト検索エンジンのテスト {i:000}",
                },
            },
        }).ToList();

        var res = await client.NativeNamespace("demo").BulkIndexAsync(docs, new BulkOptions
        {
            MaxBytesPerBatch = 4096,
            Concurrency = 1,
            ContinueOnError = true,
        });

        Assert.Equal(30, res.Indexed);
        Assert.Equal(2, res.Batches);
        Assert.Empty(res.Failures);
        Assert.Equal(new[] { 15, 15 }, batchDocCounts);
        Assert.All(batchByteLengths, len => Assert.True(len <= 4096, $"batch body was {len} bytes (> 4096)"));
    }

    [Fact]
    public async Task BulkIndexDeduplicatesOrdersInflightBarriersAndHandlesErrors()
    {
        var seenBatches = new ConcurrentQueue<List<(string Id, string Val)>>();
        var firstBatchStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirstBatch = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var sawA3BeforeFirstDone = false;
        var firstBatchReleased = 0;

        using var handler = new MockHandler(async (req, ct) =>
        {
            var body = await req.Content!.ReadAsStringAsync(ct);
            using var parsed = JsonDocument.Parse(body);
            var list = parsed.RootElement.GetProperty("documents").EnumerateArray()
                .Select(d =>
                {
                    var id = d.GetProperty("id").GetString()!;
                    var v = d.GetProperty("fields").EnumerateArray().FirstOrDefault(f => f.GetProperty("name").GetString() == "v").ValueKind != JsonValueKind.Undefined
                        ? d.GetProperty("fields").EnumerateArray().First(f => f.GetProperty("name").GetString() == "v").GetProperty("value").GetString()!
                        : "";
                    return (id, v);
                })
                .ToList();

            if (list.Any(x => x.id == "a" && x.v == "v2"))
            {
                firstBatchStarted.TrySetResult(true);
                await releaseFirstBatch.Task.WaitAsync(ct);
                Volatile.Write(ref firstBatchReleased, 1);
            }
            else if (list.Any(x => x.id == "a" && x.v == "v3") && Volatile.Read(ref firstBatchReleased) == 0)
            {
                sawA3BeforeFirstDone = true;
            }
            seenBatches.Enqueue(list);
            return JsonResp(HttpStatusCode.OK, $$"""{"indexed_count":{{list.Count}}}""");
        });

        using var client = new KoshaClient(new KoshaClientOptions
        {
            BaseUrl = "http://mock.kosha.local",
            ApiKey = "sk-test",
            HttpMessageHandler = handler,
        });

        // Batch 1 gets ("a","v2") [coalesced from v1+v2] and ("b","b1").
        // ("c","c1") triggers dispatch of batch 1 so it is in flight;
        // then ("a","v3") arrives while batch 1 is in flight -> MUST wait for batch 1 before sending!
        async IAsyncEnumerable<Dictionary<string, object?>> StreamDocs()
        {
            yield return new Dictionary<string, object?> { ["id"] = "a", ["v"] = "v1" };
            yield return new Dictionary<string, object?> { ["id"] = "a", ["v"] = "v2" };
            yield return new Dictionary<string, object?> { ["id"] = "b", ["v"] = "b1" };
            yield return new Dictionary<string, object?> { ["id"] = "c", ["v"] = "c1" };
            yield return new Dictionary<string, object?> { ["id"] = "a", ["v"] = "v3" };
            await Task.CompletedTask;
        }

        var bulkTask = client.Namespace("demo").BulkUpsertAsync(StreamDocs(), new BulkOptions
        {
            MaxDocsPerBatch = 2,
            Concurrency = 2,
        });

        await firstBatchStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await Task.Delay(50);
        // Batch containing ("a","v3") MUST NOT have started while batch 1 is still in flight.
        Assert.False(sawA3BeforeFirstDone);

        releaseFirstBatch.TrySetResult(true);
        var res = await bulkTask;
        Assert.False(sawA3BeforeFirstDone);
        Assert.Equal(4, res.Indexed);
        Assert.Equal(3, res.Batches);

        var batches = seenBatches.ToArray();
        var idxV2 = Array.FindIndex(batches, b => b.SequenceEqual(new[] { ("a", "v2"), ("b", "b1") }));
        var idxC = Array.FindIndex(batches, b => b.SequenceEqual(new[] { ("c", "c1") }));
        var idxV3 = Array.FindIndex(batches, b => b.SequenceEqual(new[] { ("a", "v3") }));
        Assert.True(idxV2 >= 0);
        Assert.True(idxC >= 0);
        Assert.True(idxV3 > idxV2, $"expected a:v3 batch ({idxV3}) after a:v2 batch ({idxV2})");

        // Failure modes: ContinueOnError = false throws KoshaBulkException; ContinueOnError = true collects failures.
        var fBatch = 0;
        using var failHandler = new MockHandler((_, _) =>
        {
            var n = Interlocked.Increment(ref fBatch);
            if (n == 2)
            {
                return Task.FromResult(JsonResp(HttpStatusCode.RequestEntityTooLarge,
                    """{"code":"payload_too_large","error":"too big","retryable":false}"""));
            }
            return Task.FromResult(JsonResp(HttpStatusCode.OK, """{"indexed_count":1}"""));
        });
        using var failClient = new KoshaClient(new KoshaClientOptions
        {
            BaseUrl = "http://mock.kosha.local",
            ApiKey = "sk-test",
            HttpMessageHandler = failHandler,
        });

        var sampleDocs = new[]
        {
            new Dictionary<string, object?> { ["id"] = "ok1", ["t"] = "x" },
            new Dictionary<string, object?> { ["id"] = "big", ["t"] = "x" },
            new Dictionary<string, object?> { ["id"] = "ok2", ["t"] = "x" },
        };

        var bulkEx = await Assert.ThrowsAsync<KoshaBulkException>(() =>
            failClient.Namespace("demo").BulkUpsertAsync(sampleDocs, new BulkOptions
            {
                MaxDocsPerBatch = 1,
                Concurrency = 1,
                ContinueOnError = false,
            }));
        Assert.Equal(413, bulkEx.Status);
        Assert.Equal("payload_too_large", bulkEx.Code);
        Assert.Equal(1, bulkEx.BulkResult.Indexed);
        Assert.Single(bulkEx.BulkResult.Failures);
        Assert.Equal(new[] { "big" }, bulkEx.BulkResult.Failures[0].Ids);

        fBatch = 0;
        var contRes = await failClient.Namespace("demo").BulkUpsertAsync(sampleDocs, new BulkOptions
        {
            MaxDocsPerBatch = 1,
            Concurrency = 1,
            ContinueOnError = true,
        });
        Assert.Equal(2, contRes.Indexed);
        Assert.Equal(3, contRes.Batches);
        Assert.Single(contRes.Failures);
        Assert.Equal(new[] { "big" }, contRes.Failures[0].Ids);
    }

    // ── Cursor pagination (SearchAllAsync & IterateAsync) ───────────────────

    [Fact]
    public async Task PaginationAdvancesCursorHandlesListSortAndRejectsInvalidOptions()
    {
        Assert.Equal("j0", Pagination.SortValueOf("""["k2","j0","m9"]""", descending: false));
        Assert.Equal("m9", Pagination.SortValueOf("""["k2","j0","m9"]""", descending: true));
        Assert.Equal("", Pagination.SortValueOf("[]", descending: false));
        Assert.Equal("plain", Pagination.SortValueOf("plain", descending: false));

        var pageNum = 0;
        using var handler = new MockHandler(async (req, ct) =>
        {
            var body = await req.Content!.ReadAsStringAsync(ct);
            using var doc = JsonDocument.Parse(body);
            var root = doc.RootElement;
            var n = Interlocked.Increment(ref pageNum);
            if (n == 1)
            {
                Assert.False(root.TryGetProperty("search_after", out _));
                // SourceIncludes must preserve sort key "tag"; SourceExcludes must strip it.
                var includes = root.GetProperty("source_includes").EnumerateArray().Select(e => e.GetString()).ToList();
                Assert.Contains("tag", includes);
                return JsonResp(HttpStatusCode.OK, """
                {
                  "results": [
                    {"doc_id":"d1","score":1.0,"fields":[{"name":"tag","field_type":"Keyword","value":"[\"k1\",\"j0\"]"}]},
                    {"doc_id":"d2","score":1.0,"fields":[{"name":"tag","field_type":"Keyword","value":"[\"k2\",\"j1\"]"}]}
                  ],
                  "total_hits": 3,
                  "total_hits_relation": "eq"
                }
                """);
            }
            var sa = root.GetProperty("search_after").EnumerateArray().Select(e => e.GetString()).ToArray();
            Assert.Equal(new[] { "j1", "d2" }, sa);
            return JsonResp(HttpStatusCode.OK, """
            {
              "results": [
                {"doc_id":"d3","score":1.0,"fields":[{"name":"tag","field_type":"Keyword","value":"[\"k3\"]"}]}
              ],
              "total_hits": 3,
              "total_hits_relation": "eq"
            }
            """);
        });

        using var client = new KoshaClient(new KoshaClientOptions
        {
            BaseUrl = "http://mock.kosha.local",
            ApiKey = "sk-test",
            HttpMessageHandler = handler,
        });

        var hits = new List<SearchHit>();
        await foreach (var hit in client.Namespace("demo").IterateAsync(
            "",
            new SearchOptions { Sort = new[] { "tag" }, Select = new[] { "title" } },
            pageSize: 2))
        {
            hits.Add(hit);
        }

        Assert.Equal(new[] { "d1", "d2", "d3" }, hits.Select(h => h.Id).ToArray());
        Assert.Equal(2, pageNum);

        // Pre-flight rejections.
        await Assert.ThrowsAsync<KoshaConfigException>(async () =>
        {
            await foreach (var _ in client.NativeNamespace("demo").SearchAllAsync(new KoshaServiceSearchBody { From = 10 })) { }
        });
        await Assert.ThrowsAsync<KoshaConfigException>(async () =>
        {
            await foreach (var _ in client.NativeNamespace("demo").SearchAllAsync(new KoshaServiceSearchBody { Mode = "semantic" })) { }
        });
        await Assert.ThrowsAsync<KoshaConfigException>(async () =>
        {
            await foreach (var _ in client.Namespace("demo").IterateAsync("q", new SearchOptions { Highlight = new[] { "title" } })) { }
        });
        await Assert.ThrowsAsync<KoshaConfigException>(async () =>
        {
            await foreach (var _ in client.Namespace("demo").IterateAsync("q", new SearchOptions { Offset = 5 })) { }
        });
    }

    // ── SearchMany, SetShards, Get, Semantic/Hybrid, Branches, Raw Request ──

    [Fact]
    public async Task SearchManyPreservesOrderBoundsConcurrencyAndIsolatesErrors()
    {
        var current = 0;
        var peak = 0;

        using var handler = new MockHandler(async (req, ct) =>
        {
            var active = Interlocked.Increment(ref current);
            int prev;
            while (active > (prev = Volatile.Read(ref peak)))
            {
                Interlocked.CompareExchange(ref peak, active, prev);
            }
            try
            {
                var body = await req.Content!.ReadAsStringAsync(ct);
                using var doc = JsonDocument.Parse(body);
                var q = doc.RootElement.GetProperty("query_text").GetString()!;
                if (q == "one")
                {
                    await Task.Delay(40, ct);
                }
                if (q == "bad")
                {
                    return JsonResp(HttpStatusCode.BadRequest,
                        """{"code":"invalid_query","error":"bad query","retryable":false}""");
                }
                return JsonResp(HttpStatusCode.OK,
                    $$"""{"results":[{"doc_id":"hit-{{q}}","score":1.0,"fields":[]}],"total_hits":1,"total_hits_relation":"eq"}""");
            }
            finally
            {
                Interlocked.Decrement(ref current);
            }
        });

        using var client = new KoshaClient(new KoshaClientOptions
        {
            BaseUrl = "http://mock.kosha.local",
            ApiKey = "sk-test",
            HttpMessageHandler = handler,
        });

        var ns = client.Namespace("demo", new NamespaceOptions { Consistency = Consistency.Strong });
        var outcomes = await ns.SearchManyAsync(
            new[]
            {
                new SearchQuery { Text = "one" },
                new SearchQuery { Text = "bad" },
                new SearchQuery { Text = "two" },
                new SearchQuery { Text = "three" },
            },
            concurrency: 2);

        Assert.Equal(4, outcomes.Count);
        Assert.True(peak <= 2, $"expected peak concurrency <= 2, saw {peak}");
        Assert.True(outcomes[0].IsSuccess);
        Assert.Equal("hit-one", outcomes[0].Result!.Hits[0].Id);
        Assert.False(outcomes[1].IsSuccess);
        Assert.True(outcomes[1].Error!.IsInvalidArgument);
        Assert.Equal("hit-two", outcomes[2].Result!.Hits[0].Id);
        Assert.Equal("hit-three", outcomes[3].Result!.Hits[0].Id);

        await Assert.ThrowsAsync<KoshaConfigException>(() =>
            ns.SearchManyAsync(Array.Empty<SearchQuery>(), KoshaNamespace.MaxSearchManyConcurrency + 1));
    }

    [Fact]
    public async Task FacadeOperationsSetShardsGetCreateConflictSemanticHybridAndBranches()
    {
        var seenPaths = new ConcurrentQueue<string>();

        using var handler = new MockHandler(async (req, ct) =>
        {
            var path = req.RequestUri!.AbsolutePath;
            seenPaths.Enqueue($"{req.Method.Method} {path}");
            var body = req.Content != null ? await req.Content.ReadAsStringAsync(ct) : "";

            if (path == "/v1/namespaces" && req.Method == HttpMethod.Post)
            {
                return JsonResp(HttpStatusCode.Conflict, """{"code":"already_exists","error":"exists","retryable":false}""");
            }
            if (path == "/v1/namespaces/big/shards" && req.Method == HttpMethod.Post)
            {
                using var doc = JsonDocument.Parse(body);
                var n = doc.RootElement.GetProperty("shards").GetInt64();
                return JsonResp(HttpStatusCode.OK, $$"""{"namespace":"big","shards":{{n}},"changed":true}""");
            }
            if (path == "/v1/namespaces/big/search" && req.Method == HttpMethod.Post)
            {
                if (body.Contains("missing-id"))
                {
                    return JsonResp(HttpStatusCode.OK, """{"results":[],"total_hits":0,"total_hits_relation":"eq"}""");
                }
                return JsonResp(HttpStatusCode.OK, """
                {
                  "results": [
                    {"doc_id":"doc-1","score":1.5,"fields":[{"name":"title","field_type":"Text","value":"hello"},{"name":"year","field_type":"Float","value":"2024"}]}
                  ],
                  "total_hits": 1,
                  "total_hits_relation": "eq"
                }
                """);
            }
            if (path == "/v1/namespaces/big/branch" && req.Method == HttpMethod.Post)
            {
                return JsonResp(HttpStatusCode.OK, """{"name":"big-b1"}""");
            }
            if (path == "/v1/namespaces/big/branches" && req.Method == HttpMethod.Get)
            {
                return JsonResp(HttpStatusCode.OK, """{"branches":[{"name":"big-b1","parent":"big"}]}""");
            }
            if (path == "/v1/namespaces/big-b1/branch" && req.Method == HttpMethod.Delete)
            {
                return JsonResp(HttpStatusCode.OK, """{"acknowledged":true}""");
            }
            return JsonResp(HttpStatusCode.OK, """{"acknowledged":true}""");
        });

        using var client = new KoshaClient(new KoshaClientOptions
        {
            BaseUrl = "http://mock.kosha.local",
            ApiKey = "sk-test",
            HttpMessageHandler = handler,
        });

        var ns = client.Namespace("big", new NamespaceOptions { Types = new Dictionary<string, string> { ["status"] = "keyword" } });

        // CreateAsync with existOk: true returns false on 409 already_exists.
        Assert.False(await ns.CreateAsync(existOk: true));
        await Assert.ThrowsAsync<KoshaException>(() => ns.CreateAsync(existOk: false));

        // SetShards validation + call.
        await Assert.ThrowsAsync<KoshaConfigException>(() => client.SetShardsAsync("big", 0));
        await Assert.ThrowsAsync<KoshaConfigException>(() => client.SetShardsAsync("big", 257));
        var shardsResp = await client.SetShardsAsync("big", 8);
        Assert.Equal(8, shardsResp.Shards);
        Assert.True(shardsResp.Changed);

        // GetAsync hit + miss.
        var found = await ns.GetAsync("doc-1", new GetOptions { Select = new[] { "title", "year" } });
        Assert.NotNull(found);
        Assert.Equal("hello", found!["title"]);
        Assert.Equal(2024L, found["year"]);
        Assert.Null(await ns.GetAsync("missing-id"));

        // Semantic & Hybrid validation + calls.
        await Assert.ThrowsAsync<KoshaConfigException>(() => ns.SemanticSearchAsync("emb", new SemanticOptions()));
        await Assert.ThrowsAsync<KoshaConfigException>(() => ns.HybridSearchAsync("", "emb"));
        var semRes = await ns.SemanticSearchAsync("emb", new SemanticOptions { Text = "contract", K = 5 });
        Assert.Single(semRes.Hits);
        var hybRes = await ns.HybridSearchAsync("contract", "emb", new HybridOptions { K = 20, RankConstant = 60 });
        Assert.Single(hybRes.Hits);

        // Branches preserve types and call expected routes.
        var branch = await ns.CreateBranchAsync("big-b1");
        Assert.Equal("big-b1", branch.Name);
        Assert.Equal(FieldType.Keyword, branch.Types["status"]);
        var branches = await ns.ListBranchesAsync();
        Assert.Single(branches);
        Assert.Equal("big-b1", branches[0].Name);
        await branch.DeleteBranchAsync();

        // Raw RequestJsonAsync.
        var raw = await client.RequestJsonAsync(HttpMethod.Post, "/v1/namespaces/big/search", new { query_text = "x" });
        Assert.Equal(1, raw.GetProperty("total_hits").GetInt32());
    }

    [Fact]
    public async Task PaginationStripsSortKeysFromSourceExcludesAndDetectsStuckCursor()
    {
        var seenExcludes = new List<List<string>>();
        using var handler = new MockHandler(async (req, ct) =>
        {
            var body = await req.Content!.ReadAsStringAsync(ct);
            using var doc = JsonDocument.Parse(body);
            if (doc.RootElement.TryGetProperty("source_excludes", out var exEl))
            {
                seenExcludes.Add(exEl.EnumerateArray().Select(e => e.GetString()!).ToList());
            }
            // Return identical doc_id repeatedly to trigger stuck-cursor detection.
            return JsonResp(HttpStatusCode.OK, """
            {
              "results": [{"doc_id":"same","score":1.0,"fields":[]}],
              "total_hits": 2,
              "total_hits_relation": "eq"
            }
            """);
        });

        using var client = new KoshaClient(new KoshaClientOptions
        {
            BaseUrl = "http://mock.kosha.local",
            ApiKey = "sk-test",
            HttpMessageHandler = handler,
        });

        var searchReq = new KoshaServiceSearchBody
        {
            QueryText = "",
            Sort = new List<JsonElement> { JsonDocument.Parse("""{"tag":{"order":"asc"}}""").RootElement.Clone() },
            SourceExcludes = new List<string> { "tag", "body" },
        };

        await Assert.ThrowsAsync<KoshaConfigException>(async () =>
        {
            await foreach (var _ in client.NativeNamespace("demo").SearchAllAsync(searchReq, pageSize: 1))
            {
            }
        });

        Assert.NotEmpty(seenExcludes);
        Assert.DoesNotContain("tag", seenExcludes[0]);
        Assert.Contains("body", seenExcludes[0]);
    }

    [Fact]
    public async Task SearchManyHonoursCancellationToken()
    {
        using var handler = new MockHandler(async (_, ct) =>
        {
            await Task.Delay(TimeSpan.FromSeconds(5), ct);
            return JsonResp(HttpStatusCode.OK, """{"results":[],"total_hits":0,"total_hits_relation":"eq"}""");
        });

        using var client = new KoshaClient(new KoshaClientOptions
        {
            BaseUrl = "http://mock.kosha.local",
            ApiKey = "sk-test",
            HttpMessageHandler = handler,
        });

        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(40));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            client.Namespace("demo").SearchManyAsync(
                new[] { new SearchQuery { Text = "a" }, new SearchQuery { Text = "b" } },
                concurrency: 2,
                cancellationToken: cts.Token));
    }

    [Fact]
    public async Task BulkReplacementOverflowEvictsEarlierUnsentOccurrence()
    {
        var seenBatches = new List<List<(string Id, string Val)>>();
        using var handler = new MockHandler(async (req, ct) =>
        {
            var body = await req.Content!.ReadAsStringAsync(ct);
            using var parsed = JsonDocument.Parse(body);
            var list = parsed.RootElement.GetProperty("documents").EnumerateArray()
                .Select(d =>
                {
                    var id = d.GetProperty("id").GetString()!;
                    var v = d.GetProperty("fields").EnumerateArray().First(f => f.GetProperty("name").GetString() == "v").GetProperty("value").GetString()!;
                    return (id, v);
                })
                .ToList();
            seenBatches.Add(list);
            return JsonResp(HttpStatusCode.OK, $$"""{"indexed_count":{{list.Count}}}""");
        });

        using var client = new KoshaClient(new KoshaClientOptions
        {
            BaseUrl = "http://mock.kosha.local",
            ApiKey = "sk-test",
            HttpMessageHandler = handler,
        });

        var docs = new[]
        {
            new V1Document { Id = "a", Fields = new List<V1Field> { new() { Name = "v", FieldType = "Text", Value = "short" } } },
            new V1Document { Id = "b", Fields = new List<V1Field> { new() { Name = "v", FieldType = "Text", Value = "short" } } },
            // Much larger replacement for "a" that cannot fit alongside "b" within 200 bytes.
            new V1Document { Id = "a", Fields = new List<V1Field> { new() { Name = "v", FieldType = "Text", Value = new string('z', 150) } } },
        };

        var res = await client.NativeNamespace("demo").BulkIndexAsync(docs, new BulkOptions
        {
            MaxBytesPerBatch = 200,
            Concurrency = 1,
        });

        Assert.Equal(2, res.Indexed);
        Assert.Equal(2, res.Batches);
        Assert.Equal(new[] { ("b", "short") }, seenBatches[0]);
        Assert.Equal(new[] { ("a", new string('z', 150)) }, seenBatches[1]);
    }

    // ── Helpers ─────────────────────────────────────────────────────────────

    private static Dictionary<string, object?> JsonObjectToDict(JsonElement obj)
    {
        var dict = new Dictionary<string, object?>(StringComparer.Ordinal);
        foreach (var p in obj.EnumerateObject())
        {
            dict[p.Name] = p.Value.Clone();
        }
        return dict;
    }

    private static HttpResponseMessage JsonResp(HttpStatusCode status, string json)
    {
        return new HttpResponseMessage(status)
        {
            Content = new StringContent(json, Encoding.UTF8, "application/json"),
        };
    }

    private sealed class MockHandler : HttpMessageHandler
    {
        private readonly Func<HttpRequestMessage, CancellationToken, Task<HttpResponseMessage>> _fn;

        public MockHandler(Func<HttpRequestMessage, CancellationToken, Task<HttpResponseMessage>> fn)
        {
            _fn = fn;
        }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            return _fn(request, cancellationToken);
        }
    }
}
