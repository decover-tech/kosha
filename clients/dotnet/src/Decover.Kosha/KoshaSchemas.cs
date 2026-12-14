using Decover.Kosha.Generated;

namespace Decover.Kosha;

/// <summary>
/// Schema presets for common Kosha workloads (<c>clients/SDK.md</c>).
/// </summary>
public static class KoshaSchemas
{
    /// <summary>
    /// Returns a namespace schema preset for agent memory and natural-language questions:
    /// standard tokenizing, English stopwords, stemming, and match-any (<c>"or"</c>) default operator.
    /// </summary>
    public static V1NamespaceSchema NaturalLanguage(Dictionary<string, V1FieldSchema>? fields = null)
    {
        return new V1NamespaceSchema
        {
            DefaultAnalyzer = new List<string> { "standard", "stop", "stem" },
            DefaultOperator = WireEnums.V1NamespaceSchemaDefaultOperatorOr,
            Fields = fields != null
                ? new Dictionary<string, V1FieldSchema>(fields, StringComparer.Ordinal)
                : null,
        };
    }
}
