// Kosha quickstart: write ordinary documents, then search them.
//
//   export KOSHA_HOST=... KOSHA_API_KEY=...
//   dotnet run

using Decover.Kosha;

using var client = KoshaClient.FromEnv(); // reads KOSHA_HOST and KOSHA_API_KEY
var suffix = (uint)(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() & 0xFFFF_FFFF);
var nsName = $"quickstart-{suffix:x}";
var docs = client.Namespace(nsName, new NamespaceOptions
{
    Types = new Dictionary<string, string> { ["status"] = "keyword" },
});

await docs.CreateAsync(existOk: true);
try
{
    await docs.UpsertAsync(new[]
    {
        new Dictionary<string, object?>
        {
            ["id"] = "1",
            ["title"] = "breach of contract",
            ["status"] = "open",
            ["year"] = 2024,
        },
        new Dictionary<string, object?>
        {
            ["id"] = "2",
            ["title"] = "merger antitrust review",
            ["status"] = "closed",
            ["year"] = 2023,
        },
    });

    var res = await docs.SearchAsync("breach", new SearchOptions
    {
        Filter = F.Eq("status", "open"),
        Limit = 5,
    });

    foreach (var hit in res.Hits)
    {
        Console.WriteLine($"{hit.Id} {hit.Score} {hit.Document["title"]}");
    }
    if (res.Hits.Count != 1 || res.Hits[0].Id != "1")
    {
        throw new InvalidOperationException($"unexpected hits count={res.Hits.Count}");
    }

    var doc = await docs.GetAsync("2") ?? throw new InvalidOperationException("doc 2 not found");
    if (!Equals(doc["year"], 2023L))
    {
        throw new InvalidOperationException($"unexpected doc 2 year: {doc["year"]}");
    }

    var count = await docs.CountAsync(exact: true);
    Console.WriteLine($"count: {count.Count}");
}
finally
{
    await client.DeleteNamespaceAsync(docs.Name);
}
