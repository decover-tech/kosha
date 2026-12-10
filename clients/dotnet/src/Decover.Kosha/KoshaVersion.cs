using System.Runtime.InteropServices;

namespace Decover.Kosha;

/// <summary>
/// SDK version and User-Agent metadata.
/// </summary>
public static class KoshaVersion
{
    /// <summary>
    /// Package version sent in the <c>User-Agent</c> header.
    /// </summary>
    public const string Version = "0.1.0";

    internal static string UserAgent { get; } = BuildUserAgent();

    private static string BuildUserAgent()
    {
        var os = RuntimeInformation.IsOSPlatform(OSPlatform.Linux) ? "linux"
            : RuntimeInformation.IsOSPlatform(OSPlatform.OSX) ? "macos"
            : RuntimeInformation.IsOSPlatform(OSPlatform.Windows) ? "windows"
            : "unknown";
        var arch = RuntimeInformation.ProcessArchitecture.ToString().ToLowerInvariant();
        return $"kosha-dotnet/{Version} (.NET/{Environment.Version}; {os}/{arch})";
    }
}
