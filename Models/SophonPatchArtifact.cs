using KitsuneSophonDownloader;

namespace KitsuneSophonDownloader.Models;

public sealed class SophonPatchArtifact
{
    public required string TargetFile { get; init; }
    public required string OutputFile { get; init; }
    public required bool IsNewFile { get; init; }
    public required long TargetSize { get; init; }
    public string TargetMd5 { get; init; } = string.Empty;
    public required SophonPatch Patch { get; init; }
}
