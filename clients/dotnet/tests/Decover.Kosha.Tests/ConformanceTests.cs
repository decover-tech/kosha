using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.RegularExpressions;
using Decover.Kosha.Generated;
using Xunit;

namespace Decover.Kosha.Tests;

/// <summary>
/// Shared SDK conformance suite (<c>clients/conformance</c>), .NET runner.
/// <para>
/// <see cref="ConformanceRunnerImplementsSchema"/> always runs offline;
/// <see cref="ConformanceSuiteAsync"/> returns cleanly when <c>KOSHA_CONFORMANCE_URL</c> is unset.
/// </para>
/// </summary>
public sealed class ConformanceTests
{
    private const string ConfLang = "dotnet";

    private static readonly string[] SupportedOps =
    {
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
        "raw_request",
    };

    private static readonly string[] SupportedMatchers =
    {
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
        "max_elapsed_ms",
    };

    private static readonly Regex TemplateRegex = new(@"\{i(?:%(\d+))?(?::0(\d+))?\}", RegexOptions.Compiled);
    private static readonly Regex SlugRegex = new(@"[^a-z0-9]+", RegexOptions.Compiled);

    private static readonly JsonSerializerOptions WireJson = new()
    {
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
    };

    private static string ConfRoot()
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

    private static string EnvOr(string name, string fallback)
    {
        var val = Environment.GetEnvironmentVariable(name);
        return string.IsNullOrEmpty(val) ? fallback : val;
    }

    private static string RenderTemplate(string template, int index)
    {
        return TemplateRegex.Replace(template, match =>
        {
            var n = index;
            if (match.Groups[1].Success)
            {
                var modulus = int.Parse(match.Groups[1].Value, CultureInfo.InvariantCulture);
                n = index % modulus;
            }
            var s = n.ToString(CultureInfo.InvariantCulture);
            if (match.Groups[2].Success)
            {
                var width = int.Parse(match.Groups[2].Value, CultureInfo.InvariantCulture);
                s = s.PadLeft(width, '0');
            }
            return s;
        });
    }

    private static List<V1Document> GenerateDocs(JsonElement spec)
    {
        var count = spec.GetProperty("count").GetInt32();
        var idTemplate = spec.GetProperty("id").GetString() ?? string.Empty;

        var hasFields = spec.TryGetProperty("fields", out var fieldsObj) && fieldsObj.ValueKind == JsonValueKind.Object;
        var fieldNames = hasFields
            ? fieldsObj.EnumerateObject().Select(p => p.Name).OrderBy(n => n, StringComparer.Ordinal).ToList()
            : new List<string>();

        var docs = new List<V1Document>(count);
        for (var i = 0; i < count; i++)
        {
            var fields = new List<V1Field>(fieldNames.Count);
            if (hasFields)
            {
                foreach (var name in fieldNames)
                {
                    var f = fieldsObj.GetProperty(name);
                    fields.Add(new V1Field
                    {
                        Name = name,
                        FieldType = f.GetProperty("type").GetString() ?? string.Empty,
                        Value = RenderTemplate(f.GetProperty("value").GetString() ?? string.Empty, i),
                    });
                }
            }
            docs.Add(new V1Document
            {
                Id = RenderTemplate(idTemplate, i),
                Fields = fields,
            });
        }
        return docs;
    }

    private static JsonElement Substitute(JsonElement element, string ns, string big)
    {
        var substituted = SubstituteToObj(element, ns, big);
        var bytes = JsonSerializer.SerializeToUtf8Bytes(substituted, WireJson);
        using var doc = JsonDocument.Parse(bytes);
        return doc.RootElement.Clone();
    }

    private static object? SubstituteToObj(JsonElement element, string ns, string big)
    {
        switch (element.ValueKind)
        {
            case JsonValueKind.String:
                return (element.GetString() ?? string.Empty).Replace("$NS", ns, StringComparison.Ordinal).Replace("$BIG", big, StringComparison.Ordinal);
            case JsonValueKind.Array:
                return element.EnumerateArray().Select(e => SubstituteToObj(e, ns, big)).ToList();
            case JsonValueKind.Object:
            {
                var dict = new Dictionary<string, object?>(StringComparer.Ordinal);
                foreach (var p in element.EnumerateObject())
                {
                    dict[p.Name] = SubstituteToObj(p.Value, ns, big);
                }
                return dict;
            }
            case JsonValueKind.True:
                return true;
            case JsonValueKind.False:
                return false;
            case JsonValueKind.Null:
            case JsonValueKind.Undefined:
                return null;
            case JsonValueKind.Number:
                return element.TryGetInt64(out var l) ? l : element.GetDouble();
            default:
                return element.GetRawText();
        }
    }

    private static List<V1Document> ParseDocuments(JsonElement el)
    {
        if (el.ValueKind == JsonValueKind.Object &&
            el.TryGetProperty("generate", out var gen) &&
            gen.ValueKind == JsonValueKind.Object)
        {
            return GenerateDocs(gen);
        }
        return JsonSerializer.Deserialize<List<V1Document>>(el.GetRawText(), WireJson) ?? new List<V1Document>();
    }

    private sealed class ConfResult
    {
        public List<string> Ids { get; set; } = new();
        public long? TotalHits { get; set; }
        public long? Count { get; set; }
        public long? Indexed { get; set; }
        public long? Batches { get; set; }
        public List<string> FailedIds { get; set; } = new();

        public static ConfResult WithIds(List<string> ids) => new()
        {
            Ids = ids,
            Count = ids.Count,
        };
    }

    private static KoshaClient BuildClient(string baseUrl, string apiKey, JsonElement? clientCfg)
    {
        TimeSpan? timeout = null;
        var retry = new RetryPolicy();

        if (clientCfg is { ValueKind: JsonValueKind.Object } cfg)
        {
            if (cfg.TryGetProperty("timeout_ms", out var tEl) && tEl.ValueKind == JsonValueKind.Number)
            {
                timeout = TimeSpan.FromMilliseconds(tEl.GetInt64());
            }

            var maxAttempts = cfg.TryGetProperty("max_attempts", out var maEl) && maEl.ValueKind == JsonValueKind.Number
                ? maEl.GetInt32()
                : retry.MaxAttempts;
            var totalBudget = cfg.TryGetProperty("total_budget_ms", out var tbEl) && tbEl.ValueKind == JsonValueKind.Number
                ? TimeSpan.FromMilliseconds(tbEl.GetInt64())
                : retry.TotalBudget;

            retry = new RetryPolicy
            {
                MaxAttempts = maxAttempts,
                TotalBudget = totalBudget,
            };
        }

        return new KoshaClient(new KoshaClientOptions
        {
            BaseUrl = baseUrl,
            ApiKey = apiKey,
            Timeout = timeout,
            RetryPolicy = retry,
        });
    }

    private static async Task<(ConfResult Result, KoshaException? Error)> RunOpAsync(
        KoshaClient client,
        JsonElement step,
        string ns,
        string big,
        string tag)
    {
        var op = step.GetProperty("op").GetString()!;
        JsonElement? subArgs = step.TryGetProperty("args", out var rawArgs) && rawArgs.ValueKind == JsonValueKind.Object
            ? Substitute(rawArgs, ns, big)
            : null;

        var target = ns;
        if (subArgs is { } argsObj &&
            argsObj.TryGetProperty("namespace", out var nsEl) &&
            nsEl.ValueKind == JsonValueKind.String)
        {
            target = nsEl.GetString() ?? ns;
        }

        var retryNonIdempotent = step.TryGetProperty("client", out var cEl) &&
            cEl.ValueKind == JsonValueKind.Object &&
            cEl.TryGetProperty("retry_non_idempotent", out var rniEl) &&
            rniEl.ValueKind == JsonValueKind.True;

        var callOpts = new CallOptions
        {
            RetryNonIdempotent = retryNonIdempotent,
            Headers = new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["X-Conformance-Case"] = tag,
            },
        };

        try
        {
            switch (op)
            {
                case "create_namespace":
                {
                    V1NamespaceSchema? schema = null;
                    if (subArgs is { } a && a.TryGetProperty("schema", out var sEl) && sEl.ValueKind == JsonValueKind.Object)
                    {
                        schema = JsonSerializer.Deserialize<V1NamespaceSchema>(sEl.GetRawText(), WireJson);
                    }
                    await client.CreateNamespaceAsync(target, schema, callOpts);
                    return (new ConfResult(), null);
                }
                case "list_namespaces":
                {
                    var r = await client.ListNamespacesAsync(callOpts);
                    var ids = (r.Namespaces ?? new List<V1ListedNamespace>())
                        .Where(n => !string.IsNullOrEmpty(n.Name))
                        .Select(n => n.Name!)
                        .ToList();
                    return (ConfResult.WithIds(ids), null);
                }
                case "whoami":
                {
                    var r = await client.WhoAmIAsync(callOpts);
                    var ids = r.Key?.Scopes ?? new List<string>();
                    return (ConfResult.WithIds(ids), null);
                }
                case "list_embedding_models":
                {
                    var r = await client.ListEmbeddingModelsAsync(callOpts);
                    var ids = (r.Models ?? new List<V1EmbeddingModel>())
                        .Where(m => !string.IsNullOrEmpty(m.Model))
                        .Select(m => m.Model!)
                        .ToList();
                    return (ConfResult.WithIds(ids), null);
                }
                case "delete_namespace":
                {
                    await client.DeleteNamespaceAsync(target, callOpts);
                    return (new ConfResult(), null);
                }
                case "put_schema":
                {
                    var schema = JsonSerializer.Deserialize<V1NamespaceSchema>(
                        subArgs!.Value.GetProperty("schema").GetRawText(), WireJson)!;
                    await client.NativeNamespace(target).PutSchemaAsync(schema, callOpts);
                    return (new ConfResult(), null);
                }
                case "get_schema":
                {
                    var r = await client.NativeNamespace(target).GetSchemaAsync(callOpts);
                    var ids = r.Schema?.Fields?.Keys.OrderBy(k => k, StringComparer.Ordinal).ToList() ?? new List<string>();
                    return (ConfResult.WithIds(ids), null);
                }
                case "upsert":
                {
                    var docs = ParseDocuments(subArgs!.Value.GetProperty("documents"));
                    var r = await client.NativeNamespace(target).UpsertAsync(docs, callOpts);
                    return (new ConfResult { Indexed = r.IndexedCount }, null);
                }
                case "merge":
                {
                    var docs = ParseDocuments(subArgs!.Value.GetProperty("documents"));
                    var r = await client.NativeNamespace(target).MergeAsync(docs, callOpts);
                    return (new ConfResult { Indexed = r.IndexedCount }, null);
                }
                case "exists":
                {
                    var ids = subArgs!.Value.GetProperty("ids").EnumerateArray().Select(e => e.GetString()!).ToList();
                    var r = await client.NativeNamespace(target).ExistsAsync(ids, callOpts);
                    return (ConfResult.WithIds(r.Existing ?? new List<string>()), null);
                }
                case "search":
                {
                    var req = JsonSerializer.Deserialize<KoshaServiceSearchBody>(
                        subArgs!.Value.GetProperty("body").GetRawText(), WireJson)!;
                    var r = await client.NativeNamespace(target).SearchAsync(req, callOpts);
                    var ids = (r.Results ?? new List<V1ScoredDocument>())
                        .Select(h => h.DocId ?? string.Empty)
                        .ToList();
                    var res = ConfResult.WithIds(ids);
                    res.TotalHits = r.TotalHits;
                    return (res, null);
                }
                case "search_all":
                {
                    var req = JsonSerializer.Deserialize<KoshaServiceSearchBody>(
                        subArgs!.Value.GetProperty("body").GetRawText(), WireJson)!;
                    var pageSize = subArgs.Value.TryGetProperty("page_size", out var psEl) && psEl.ValueKind == JsonValueKind.Number
                        ? psEl.GetInt32()
                        : 0;
                    var ids = new List<string>();
                    await foreach (var hit in client.NativeNamespace(target).SearchAllAsync(req, pageSize, callOpts))
                    {
                        ids.Add(hit.DocId ?? string.Empty);
                    }
                    return (ConfResult.WithIds(ids), null);
                }
                case "bulk_index":
                {
                    var a = subArgs!.Value;
                    var docs = ParseDocuments(a.GetProperty("documents"));
                    var opts = new BulkOptions
                    {
                        MaxDocsPerBatch = a.TryGetProperty("max_docs_per_batch", out var md) ? md.GetInt32() : 0,
                        MaxBytesPerBatch = a.TryGetProperty("max_bytes_per_batch", out var mb) ? mb.GetInt32() : 0,
                        Concurrency = a.TryGetProperty("concurrency", out var c) ? c.GetInt32() : 0,
                        ContinueOnError = a.TryGetProperty("on_error", out var oe) && oe.GetString() == "continue",
                    };
                    var r = await client.NativeNamespace(target).BulkIndexAsync(docs, opts, callOpts);
                    return (new ConfResult
                    {
                        Indexed = r.Indexed,
                        Batches = r.Batches,
                        FailedIds = r.Failures.SelectMany(f => f.Ids).ToList(),
                    }, null);
                }
                case "delete_by_query":
                {
                    var req = JsonSerializer.Deserialize<KoshaServiceDeleteByQueryBody>(
                        subArgs!.Value.GetProperty("body").GetRawText(), WireJson)!;
                    var r = await client.NativeNamespace(target).DeleteByQueryAsync(req, callOpts);
                    return (new ConfResult { Count = r.Deleted }, null);
                }
                case "flush":
                {
                    await client.NativeNamespace(target).FlushAsync(callOpts);
                    return (new ConfResult(), null);
                }
                case "stats":
                {
                    var r = await client.NativeNamespace(target).StatsAsync(callOpts);
                    return (new ConfResult { Count = r.Documents }, null);
                }
                case "raw_request":
                {
                    var a = subArgs!.Value;
                    var method = new HttpMethod(a.GetProperty("method").GetString() ?? "GET");
                    var path = a.GetProperty("path").GetString() ?? "/";
                    object? body = a.TryGetProperty("body", out var bEl) && bEl.ValueKind != JsonValueKind.Null
                        ? bEl
                        : null;
                    await client.RequestJsonAsync(method, path, body, callOpts);
                    return (new ConfResult(), null);
                }
                default:
                    throw new InvalidOperationException($"Unknown conformance op \"{op}\"");
            }
        }
        catch (KoshaBulkException be)
        {
            var res = new ConfResult
            {
                Indexed = be.BulkResult.Indexed,
                Batches = be.BulkResult.Batches,
                FailedIds = be.BulkResult.Failures.SelectMany(f => f.Ids).ToList(),
            };
            return (res, be);
        }
        catch (KoshaException ex)
        {
            return (new ConfResult(), ex);
        }
    }

    private static async Task<JsonElement?> ControlCallAsync(
        HttpClient http,
        string controlUrl,
        HttpMethod method,
        string path,
        object? body = null)
    {
        var url = controlUrl.TrimEnd('/') + path;
        using var req = new HttpRequestMessage(method, url);
        if (body != null)
        {
            req.Content = new StringContent(JsonSerializer.Serialize(body, WireJson), Encoding.UTF8, "application/json");
        }
        using var resp = await http.SendAsync(req);
        Assert.Equal(200, (int)resp.StatusCode);
        var text = await resp.Content.ReadAsStringAsync();
        if (string.IsNullOrWhiteSpace(text))
        {
            return null;
        }
        using var doc = JsonDocument.Parse(text);
        return doc.RootElement.Clone();
    }

    [Fact]
    public void ConformanceRunnerImplementsSchema()
    {
        var schemaPath = Path.Combine(ConfRoot(), "case.schema.json");
        using var doc = JsonDocument.Parse(File.ReadAllText(schemaPath));
        var defs = doc.RootElement.GetProperty("$defs");

        var wantOps = defs.GetProperty("op").GetProperty("enum").EnumerateArray()
            .Select(e => e.GetString()!)
            .OrderBy(s => s, StringComparer.Ordinal)
            .ToArray();
        var gotOps = SupportedOps.OrderBy(s => s, StringComparer.Ordinal).ToArray();
        Assert.Equal(wantOps, gotOps);

        var wantMatchers = defs.GetProperty("expect").GetProperty("properties").EnumerateObject()
            .Select(p => p.Name)
            .OrderBy(s => s, StringComparer.Ordinal)
            .ToArray();
        var gotMatchers = SupportedMatchers.OrderBy(s => s, StringComparer.Ordinal).ToArray();
        Assert.Equal(wantMatchers, gotMatchers);

        Assert.Equal("d0007", RenderTemplate("d{i:04}", 7));
        Assert.Equal("t2", RenderTemplate("t{i%7}", 23));
        Assert.Equal("x02-23", RenderTemplate("x{i%7:02}-{i}", 23));
    }

    [Fact]
    public async Task ConformanceSuiteAsync()
    {
        var confUrl = Environment.GetEnvironmentVariable("KOSHA_CONFORMANCE_URL");
        if (string.IsNullOrWhiteSpace(confUrl))
        {
            return;
        }

        var confControl = Environment.GetEnvironmentVariable("KOSHA_CONFORMANCE_CONTROL") ?? string.Empty;
        var defaultRunId = (DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() % 2_176_782_336L).ToString("x", CultureInfo.InvariantCulture);
        var runId = EnvOr("KOSHA_CONFORMANCE_RUN_ID", defaultRunId);

        var keys = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["default"] = EnvOr("KOSHA_CONFORMANCE_API_KEY", "sk-kosha-dev"),
            ["small"] = EnvOr("KOSHA_CONFORMANCE_SMALL_KEY", "sk-conformance-small"),
            ["limited"] = EnvOr("KOSHA_CONFORMANCE_LIMITED_KEY", "sk-conformance-limited"),
            ["invalid"] = "sk-conformance-invalid",
        };

        var big = new string('x', 5000);
        using var http = new HttpClient();

        var casesDir = Path.Combine(ConfRoot(), "cases");
        var files = Directory.GetFiles(casesDir, "*.json").OrderBy(f => f, StringComparer.Ordinal).ToList();
        Assert.NotEmpty(files);

        var cases = new List<JsonElement>();
        foreach (var file in files)
        {
            using var doc = JsonDocument.Parse(File.ReadAllText(file));
            foreach (var c in doc.RootElement.EnumerateArray())
            {
                cases.Add(c.Clone());
            }
        }

        foreach (var tc in cases)
        {
            var caseId = tc.GetProperty("id").GetString()!;
            var hasFaults = tc.TryGetProperty("faults", out var faultsEl) && faultsEl.ValueKind == JsonValueKind.Array && faultsEl.GetArrayLength() > 0;
            var steps = tc.GetProperty("steps").EnumerateArray().ToList();
            var needsProxy = hasFaults || steps.Any(s =>
                s.TryGetProperty("expect", out var exEl) &&
                exEl.ValueKind == JsonValueKind.Object &&
                (exEl.TryGetProperty("attempts", out _) || exEl.TryGetProperty("attempts_min", out _)));

            if (needsProxy && string.IsNullOrEmpty(confControl))
            {
                continue;
            }

            var key = $"{ConfLang}-{runId}-{caseId}";
            var ns = $"conf-{ConfLang}-{runId}-{SlugRegex.Replace(caseId, "-")}";
            var tenant = tc.TryGetProperty("tenant", out var tEl) && !string.IsNullOrEmpty(tEl.GetString())
                ? tEl.GetString()!
                : "default";
            var apiKey = keys[tenant];

            string? failure = null;

            try
            {
                if (hasFaults)
                {
                    await ControlCallAsync(http, confControl, HttpMethod.Post, "/faults", new
                    {
                        @case = key,
                        rules = faultsEl,
                    });
                }

                if (tc.TryGetProperty("setup", out var setupEl) && setupEl.ValueKind == JsonValueKind.Array)
                {
                    using var setupClient = BuildClient(confUrl, apiKey, null);
                    foreach (var s in setupEl.EnumerateArray())
                    {
                        var (_, setupErr) = await RunOpAsync(setupClient, s, ns, big, $"{key}#setup");
                        if (setupErr != null)
                        {
                            Assert.Fail($"case {caseId} setup {s.GetProperty("op").GetString()} failed: {setupErr}");
                        }
                    }
                }

                for (var idx = 0; idx < steps.Count && failure == null; idx++)
                {
                    var step = steps[idx];
                    var tag = $"{key}#{idx}";
                    var want = step.TryGetProperty("expect", out var rawExpect) && rawExpect.ValueKind == JsonValueKind.Object
                        ? Substitute(rawExpect, ns, big)
                        : JsonDocument.Parse("{}").RootElement.Clone();

                    JsonElement? stepClientCfg = step.TryGetProperty("client", out var scEl) && scEl.ValueKind == JsonValueKind.Object
                        ? scEl
                        : null;

                    using var stepClient = BuildClient(confUrl, apiKey, stepClientCfg);
                    var sw = Stopwatch.StartNew();
                    var (res, err) = await RunOpAsync(stepClient, step, ns, big, tag);
                    sw.Stop();

                    var hasErrorMatcher = want.TryGetProperty("error", out _);
                    if (!hasErrorMatcher && err != null)
                    {
                        failure = $"case {caseId} step {idx} ({step.GetProperty("op").GetString()}) failed unexpectedly: {err}";
                        break;
                    }

                    var matcherProps = want.EnumerateObject().OrderBy(p => p.Name, StringComparer.Ordinal).ToList();
                    foreach (var matcher in matcherProps)
                    {
                        var checkErr = await CheckMatcherAsync(matcher.Name, matcher.Value, res, err, sw.Elapsed, http, confControl, key, tag);
                        if (checkErr != null)
                        {
                            failure = $"case {caseId} step {idx} ({step.GetProperty("op").GetString()}) matcher {matcher.Name}: {checkErr}";
                            break;
                        }
                    }
                }
            }
            finally
            {
                if (hasFaults && !string.IsNullOrEmpty(confControl))
                {
                    try
                    {
                        using var delReq = new HttpRequestMessage(
                            HttpMethod.Delete,
                            $"{confControl.TrimEnd('/')}/faults?case={Uri.EscapeDataString(key)}");
                        await http.SendAsync(delReq);
                    }
                    catch
                    {
                        // Best-effort fault cleanup.
                    }
                }

                try
                {
                    using var cleanupClient = new KoshaClient(new KoshaClientOptions
                    {
                        BaseUrl = confUrl,
                        ApiKey = apiKey,
                        RetryPolicy = new RetryPolicy { MaxAttempts = 1 },
                    });
                    await cleanupClient.DeleteNamespaceAsync(ns, new CallOptions
                    {
                        Headers = new Dictionary<string, string> { ["X-Conformance-Case"] = $"{key}#cleanup" },
                    });
                }
                catch
                {
                    // Namespace may not exist or already deleted.
                }
            }

            if (failure != null)
            {
                Assert.Fail(failure);
            }
        }
    }

    private static async Task<string?> CheckMatcherAsync(
        string name,
        JsonElement expected,
        ConfResult res,
        KoshaException? err,
        TimeSpan elapsed,
        HttpClient http,
        string confControl,
        string key,
        string tag)
    {
        switch (name)
        {
            case "ok":
                return null;

            case "ids":
            {
                List<string> wantIds;
                if (expected.ValueKind == JsonValueKind.Object &&
                    expected.TryGetProperty("generate", out var gen))
                {
                    wantIds = GenerateDocs(gen).Select(d => d.Id).ToList();
                }
                else
                {
                    wantIds = expected.EnumerateArray().Select(e => e.GetString()!).ToList();
                }
                return res.Ids.SequenceEqual(wantIds, StringComparer.Ordinal)
                    ? null
                    : $"got [{string.Join(", ", res.Ids)}], want [{string.Join(", ", wantIds)}]";
            }

            case "ids_unordered":
            {
                var wantIds = expected.EnumerateArray().Select(e => e.GetString()!).OrderBy(s => s, StringComparer.Ordinal).ToList();
                var gotIds = res.Ids.OrderBy(s => s, StringComparer.Ordinal).ToList();
                return gotIds.SequenceEqual(wantIds, StringComparer.Ordinal)
                    ? null
                    : $"got [{string.Join(", ", gotIds)}], want [{string.Join(", ", wantIds)}]";
            }

            case "ids_include":
            {
                var wantIds = expected.EnumerateArray().Select(e => e.GetString()!).ToList();
                var missing = wantIds.Where(id => !res.Ids.Contains(id, StringComparer.Ordinal)).ToList();
                return missing.Count == 0
                    ? null
                    : $"missing [{string.Join(", ", missing)}] in [{string.Join(", ", res.Ids)}]";
            }

            case "total_hits":
                return CheckInt64(res.TotalHits, expected);

            case "count":
                return CheckInt64(res.Count, expected);

            case "indexed":
                return CheckInt64(res.Indexed, expected);

            case "batches":
                return CheckInt64(res.Batches, expected);

            case "unique":
            {
                var seen = new HashSet<string>(StringComparer.Ordinal);
                foreach (var id in res.Ids)
                {
                    if (!seen.Add(id))
                    {
                        return $"duplicate id \"{id}\"";
                    }
                }
                return null;
            }

            case "failed_ids":
            {
                var wantIds = expected.EnumerateArray().Select(e => e.GetString()!).OrderBy(s => s, StringComparer.Ordinal).ToList();
                var gotIds = res.FailedIds.OrderBy(s => s, StringComparer.Ordinal).ToList();
                return gotIds.SequenceEqual(wantIds, StringComparer.Ordinal)
                    ? null
                    : $"got [{string.Join(", ", gotIds)}], want [{string.Join(", ", wantIds)}]";
            }

            case "error":
                return CheckError(expected, err);

            case "attempts":
            case "attempts_min":
            {
                var log = await ControlCallAsync(http, confControl, HttpMethod.Get, $"/log?case={Uri.EscapeDataString(key)}");
                long n = 0;
                if (log is { ValueKind: JsonValueKind.Object } logObj &&
                    logObj.TryGetProperty("requests", out var reqs) &&
                    reqs.ValueKind == JsonValueKind.Array)
                {
                    foreach (var r in reqs.EnumerateArray())
                    {
                        if (r.TryGetProperty("step", out var st) && st.ValueKind == JsonValueKind.String && $"{key}#{st.GetString()}" == tag)
                        {
                            n++;
                        }
                    }
                }
                var wantN = expected.GetInt64();
                if (name == "attempts")
                {
                    return n == wantN ? null : $"attempts got {n}, want {wantN}";
                }
                return n >= wantN ? null : $"attempts {n} < {wantN}";
            }

            case "min_elapsed_ms":
            {
                var wantMs = expected.GetInt64();
                var gotMs = (long)elapsed.TotalMilliseconds;
                return gotMs >= wantMs ? null : $"elapsed {gotMs}ms < {wantMs}ms";
            }

            case "max_elapsed_ms":
            {
                var wantMs = expected.GetInt64();
                var gotMs = (long)elapsed.TotalMilliseconds;
                return gotMs <= wantMs ? null : $"elapsed {gotMs}ms > {wantMs}ms";
            }

            default:
                return $"unknown matcher \"{name}\"";
        }
    }

    private static string? CheckInt64(long? got, JsonElement expected)
    {
        var want = expected.GetInt64();
        if (!got.HasValue)
        {
            return $"got null, want {want}";
        }
        return got.Value == want ? null : $"got {got.Value}, want {want}";
    }

    private static string? CheckError(JsonElement expected, KoshaException? err)
    {
        if (err == null)
        {
            return "expected an error, the call succeeded";
        }

        if (expected.TryGetProperty("kind", out var kindEl) && kindEl.ValueKind == JsonValueKind.String)
        {
            var wantKind = kindEl.GetString()!;
            if (!string.Equals(err.ErrorKind, wantKind, StringComparison.Ordinal))
            {
                return $"error kind {err.ErrorKind}, want {wantKind} ({err.Message})";
            }
        }

        if (expected.TryGetProperty("status", out var stEl) && stEl.ValueKind == JsonValueKind.Number)
        {
            var wantStatus = stEl.GetInt32();
            if (err.Status != wantStatus)
            {
                return $"status {err.Status}, want {wantStatus} ({err.Message})";
            }
        }

        if (expected.TryGetProperty("code", out var codeEl) && codeEl.ValueKind == JsonValueKind.String)
        {
            var wantCode = codeEl.GetString()!;
            if (!string.Equals(err.Code, wantCode, StringComparison.Ordinal))
            {
                return $"code \"{err.Code}\", want \"{wantCode}\" ({err.Message})";
            }
        }

        if (expected.TryGetProperty("retryable", out var retEl) && retEl.ValueKind is JsonValueKind.True or JsonValueKind.False)
        {
            var wantRetryable = retEl.GetBoolean();
            if (err.Retryable != wantRetryable)
            {
                return $"retryable {err.Retryable}, want {wantRetryable} ({err.Message})";
            }
        }

        if (expected.TryGetProperty("has_request_id", out var ridEl) && ridEl.ValueKind is JsonValueKind.True or JsonValueKind.False)
        {
            var wantHasRid = ridEl.GetBoolean();
            var gotHasRid = !string.IsNullOrEmpty(err.RequestId);
            if (gotHasRid != wantHasRid)
            {
                return $"has_request_id {gotHasRid}, want {wantHasRid} ({err.Message})";
            }
        }

        if (expected.TryGetProperty("retry_after_ms", out var raEl) && raEl.ValueKind == JsonValueKind.Number)
        {
            var wantRa = raEl.GetInt64();
            var gotRa = err.RetryAfterMs ?? 0;
            if (gotRa != wantRa)
            {
                return $"retry_after_ms {gotRa}, want {wantRa} ({err.Message})";
            }
        }

        return null;
    }
}
