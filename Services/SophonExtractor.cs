using System.Security.Cryptography;
using System.Text;
using ProtoBuf;
using KitsuneSophonDownloader;
using KitsuneSophonDownloader.Core;
using KitsuneSophonDownloader.Models;
using ZstdSharp;

namespace KitsuneSophonDownloader.Services;

public sealed record SophonExtractResult(int ExtractedFiles, int FailedFiles, int SkippedFiles);
public sealed record SophonExtractProgress(int ProcessedFiles, int TotalFiles);

public sealed class SophonExtractionControl
{
    private readonly object _sync = new();
    private TaskCompletionSource<bool> _resumeSignal = CreateCompletedSignal();
    private bool _isPaused;

    public bool IsPaused
    {
        get
        {
            lock (_sync)
                return _isPaused;
        }
    }

    public void Pause()
    {
        lock (_sync)
        {
            if (_isPaused)
                return;

            _isPaused = true;
            _resumeSignal = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        }
    }

    public void Resume()
    {
        lock (_sync)
        {
            if (!_isPaused)
                return;

            _isPaused = false;
            _resumeSignal.TrySetResult(true);
        }
    }

    public async Task WaitIfPausedAsync(CancellationToken cancellationToken)
    {
        while (true)
        {
            Task waitTask;
            lock (_sync)
            {
                if (!_isPaused)
                    return;

                waitTask = _resumeSignal.Task;
            }

            await waitTask.WaitAsync(cancellationToken);
        }
    }

    private static TaskCompletionSource<bool> CreateCompletedSignal()
    {
        var signal = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        signal.SetResult(true);
        return signal;
    }
}

public sealed class SophonExtractor
{
    private const int BufferSize = 1024 * 1024;
    private static readonly Logger Logger = LogManager.GetCurrentClassLogger();
    private const string MetadataFileName = ".kitsune-sophon-extraction.json";
    private static readonly byte[] HdiffSignature = Encoding.ASCII.GetBytes("HDIFF13&zstd");

    public static async Task<SophonContentSet?> LoadMetadataAsync(
        string destinationDirectory,
        string? patchFromVersion = null,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(destinationDirectory))
            throw new ArgumentException("Destination directory cannot be empty.", nameof(destinationDirectory));

        string root = Path.GetFullPath(destinationDirectory);
        TryDelete(Path.Combine(root, MetadataFileName));

        SophonContentSet? recovered = await RecoverMetadataFromManifestFilesAsync(
            root, patchFromVersion, cancellationToken);

        if (recovered is not null)
        {
            Logger.Info(
                "Offline Sophon metadata recovered from local manifest files. " +
                $"Directory={root}; Files={recovered.FileCount:N0}; " +
                $"PatchArtifacts={recovered.PatchArtifacts.Count:N0}; LDiff={recovered.IsLdiffPatch}");
        }

        return recovered;
    }

    private static async Task<SophonContentSet?> RecoverMetadataFromManifestFilesAsync(
        string root,
        string? patchFromVersion,
        CancellationToken cancellationToken)
    {
        if (!Directory.Exists(root))
            return null;

        List<string> manifestPaths = Directory.EnumerateFiles(root, "*", SearchOption.TopDirectoryOnly)
            .Where(IsManifestCandidate)
            .OrderBy(path => path, StringComparer.OrdinalIgnoreCase)
            .ToList();

        if (manifestPaths.Count == 0)
            return null;

        if (!string.IsNullOrWhiteSpace(patchFromVersion))
        {
            var artifacts = new List<SophonPatchArtifact>();
            var outputPaths = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

            foreach (string manifestPath in manifestPaths)
            {
                cancellationToken.ThrowIfCancellationRequested();
                byte[] bytes = await File.ReadAllBytesAsync(manifestPath, cancellationToken);

                foreach (byte[] payload in GetManifestPayloads(bytes))
                {
                    SophonPatchManifest? manifest = TryDeserializePatchManifest(payload, patchFromVersion);
                    if (manifest is null)
                        continue;

                    foreach (SophonPatchFile file in manifest.Patches)
                    {
                        SophonPatchInfo? patchInfo = file.Patches.FirstOrDefault(info =>
                            string.Equals(info.Tag, patchFromVersion, StringComparison.OrdinalIgnoreCase));
                        SophonPatch? patch = patchInfo?.Patch;
                        if (patch is null || string.IsNullOrWhiteSpace(patch.Id))
                            continue;

                        string targetFile = NormalizeManifestPath(file.File);
                        if (string.IsNullOrWhiteSpace(targetFile))
                            continue;

                        bool isNewFile = string.IsNullOrWhiteSpace(patch.OriginalFileName);
                        string outputFile = isNewFile ? targetFile : targetFile + ".hdiff";
                        if (!outputPaths.Add(outputFile))
                            continue;

                        artifacts.Add(new SophonPatchArtifact
                        {
                            TargetFile = targetFile,
                            OutputFile = outputFile,
                            IsNewFile = isNewFile,
                            TargetSize = file.Size,
                            TargetMd5 = file.Md5 ?? string.Empty,
                            Patch = patch
                        });
                    }

                    break;
                }
            }

            if (artifacts.Count == 0)
                return null;

            return new SophonContentSet
            {
                PatchArtifacts = artifacts,
                IsPatch = true,
                IsLdiffPatch = true,
                PatchFromVersion = patchFromVersion
            };
        }

        var allFiles = new List<SophonChunkFile>();
        var knownPaths = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        foreach (string manifestPath in manifestPaths)
        {
            cancellationToken.ThrowIfCancellationRequested();
            byte[] bytes = await File.ReadAllBytesAsync(manifestPath, cancellationToken);

            foreach (byte[] payload in GetManifestPayloads(bytes))
            {
                SophonChunkManifest? manifest = TryDeserializeChunkManifest(payload);
                if (manifest is null)
                    continue;

                foreach (SophonChunkFile file in manifest.Chuncks)
                {
                    if (string.IsNullOrWhiteSpace(file.File))
                        continue;

                    string normalizedPath = NormalizeManifestPath(file.File);
                    if (string.IsNullOrWhiteSpace(normalizedPath) || !knownPaths.Add(normalizedPath))
                        continue;

                    allFiles.Add(file);
                }

                break;
            }
        }

        return allFiles.Count == 0 ? null : new SophonContentSet { AllFiles = allFiles };
    }

    private static bool IsManifestCandidate(string path)
    {
        try
        {
            var info = new FileInfo(path);
            if (info.Length == 0 || info.Length > 128L * 1024 * 1024)
                return false;

            string name = info.Name;
            if (name.StartsWith("manifest", StringComparison.OrdinalIgnoreCase))
                return true;

            string stem = Path.GetFileNameWithoutExtension(name);
            if (stem.Length >= 16 && stem.All(Uri.IsHexDigit))
                return true;

            using var input = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
            Span<byte> prefix = stackalloc byte[4];
            int read = input.Read(prefix);
            bool isZstd = read == 4 &&
                prefix[0] == 0x28 && prefix[1] == 0xB5 &&
                prefix[2] == 0x2F && prefix[3] == 0xFD;
            bool isProtobufManifest = read > 0 && prefix[0] == 0x0A;
            return isZstd || isProtobufManifest;
        }
        catch
        {
            return false;
        }
    }

    private static List<byte[]> GetManifestPayloads(byte[] bytes)
    {
        var payloads = new List<byte[]> { bytes };
        try
        {
            using Decompressor decompressor = new();
            byte[] decompressed = decompressor.Unwrap(bytes).ToArray();
            if (!decompressed.AsSpan().SequenceEqual(bytes))
                payloads.Add(decompressed);
        }
        catch {}

        return payloads;
    }

    private static SophonChunkManifest? TryDeserializeChunkManifest(byte[] payload)
    {
        try
        {
            using var stream = new MemoryStream(payload, writable: false);
            SophonChunkManifest manifest = Serializer.Deserialize<SophonChunkManifest>(stream);
            if (manifest.Chuncks.Count == 0 ||
                !manifest.Chuncks.Any(file =>
                    !string.IsNullOrWhiteSpace(file.File) &&
                    (file.IsFolder || file.Chunks.Count > 0)))
            {
                return null;
            }

            return manifest;
        }
        catch
        {
            return null;
        }
    }

    private static SophonPatchManifest? TryDeserializePatchManifest(
        byte[] payload,
        string sourceVersion)
    {
        try
        {
            using var stream = new MemoryStream(payload, writable: false);
            SophonPatchManifest manifest = Serializer.Deserialize<SophonPatchManifest>(stream);
            bool hasMatchingPatch = manifest.Patches.Any(file =>
                !string.IsNullOrWhiteSpace(file.File) &&
                file.Patches.Any(info =>
                    string.Equals(info.Tag, sourceVersion, StringComparison.OrdinalIgnoreCase) &&
                    info.Patch is not null &&
                    !string.IsNullOrWhiteSpace(info.Patch.Id) &&
                    info.Patch.PatchFileSize > 0 &&
                    info.Patch.PatchLength > 0));

            return hasMatchingPatch ? manifest : null;
        }
        catch
        {
            return null;
        }
    }

    private static string NormalizeManifestPath(string path) =>
        path.Replace('\\', '/').TrimStart('/');

    public async Task<SophonExtractResult> ExtractAsync(
        SophonContentSet content,
        string destinationDirectory,
        CancellationToken cancellationToken = default,
        IProgress<SophonExtractProgress>? progress = null,
        SophonExtractionControl? control = null)
    {
        ArgumentNullException.ThrowIfNull(content);
        if (string.IsNullOrWhiteSpace(destinationDirectory))
            throw new ArgumentException("Destination directory cannot be empty.", nameof(destinationDirectory));

        string root = Path.GetFullPath(destinationDirectory);
        TryDelete(Path.Combine(root, MetadataFileName));

        var store = new ChunkStore(root);
        if (!Directory.Exists(store.ChunkDirectory))
            throw new DirectoryNotFoundException($"Chunk cache not found: {store.ChunkDirectory}");

        HashSet<string> patchOutputFiles = content.PatchArtifacts
            .Select(artifact => NormalizePath(artifact.OutputFile))
            .ToHashSet(StringComparer.OrdinalIgnoreCase);

        List<SophonChunkFile> chunkFiles = content.AllFiles
            .Where(file => !patchOutputFiles.Contains(NormalizePath(file.File)))
            .ToList();

        int totalFiles = chunkFiles.Count(file => !file.IsFolder) + content.PatchArtifacts.Count;
        int processedFiles = 0;
        void ReportFileProcessed()
        {
            processedFiles++;
            progress?.Report(new SophonExtractProgress(processedFiles, totalFiles));
        }

        progress?.Report(new SophonExtractProgress(0, totalFiles));

        SophonExtractResult chunkResult = await ExtractChunkFilesAsync(
            chunkFiles, store, root, cancellationToken, ReportFileProcessed, control);

        SophonExtractResult patchResult = await ExtractPatchArtifactsAsync(
            content.PatchArtifacts, store, root, cancellationToken, ReportFileProcessed, control);

        return new SophonExtractResult(
            chunkResult.ExtractedFiles + patchResult.ExtractedFiles,
            chunkResult.FailedFiles + patchResult.FailedFiles,
            chunkResult.SkippedFiles + patchResult.SkippedFiles);
    }

    private static async Task<SophonExtractResult> ExtractChunkFilesAsync(
        IReadOnlyCollection<SophonChunkFile> files,
        ChunkStore store,
        string root,
        CancellationToken cancellationToken,
        Action onFileProcessed,
        SophonExtractionControl? control)
    {
        var validatedChunks = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        int extracted = 0;
        int failed = 0;
        int skipped = 0;

        foreach (SophonChunkFile entry in files)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await WaitIfPausedAsync(control, cancellationToken);
            string outputPath = GetSafeOutputPath(root, entry.File);

            if (entry.IsFolder)
            {
                Directory.CreateDirectory(outputPath);
                continue;
            }

            string[] missingChunks = entry.Chunks
                .Select(chunk => chunk.Id)
                .Distinct(StringComparer.OrdinalIgnoreCase)
                .Where(id => !File.Exists(store.GetChunkPath(id)))
                .ToArray();

            if (missingChunks.Length > 0)
            {
                skipped++;
                onFileProcessed();
                continue;
            }

            string temporaryPath = outputPath + ".sophon.tmp";
            Directory.CreateDirectory(Path.GetDirectoryName(outputPath)!);
            TryDelete(temporaryPath);

            try
            {
                foreach (SophonChunk chunk in entry.Chunks)
                {
                    if (!validatedChunks.Contains(chunk.Id))
                    {
                        await ValidateChunkAsync(chunk, store, cancellationToken, control);
                        validatedChunks.Add(chunk.Id);
                    }
                }

                await using (var output = new FileStream(
                    temporaryPath,
                    FileMode.Create,
                    FileAccess.ReadWrite,
                    FileShare.None,
                    BufferSize,
                    FileOptions.Asynchronous | FileOptions.RandomAccess))
                {
                    output.SetLength(entry.Size);

                    foreach (SophonChunk chunk in entry.Chunks.OrderBy(value => value.Offset))
                    {
                        cancellationToken.ThrowIfCancellationRequested();
                        await WaitIfPausedAsync(control, cancellationToken);
                        await using FileStream input = store.OpenChunk(chunk.Id);
                        using var decompressor = new DecompressionStream(input);
                        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.MD5);
                        output.Position = chunk.Offset;
                        byte[] buffer = new byte[BufferSize];
                        long written = 0;

                        while (true)
                        {
                            await WaitIfPausedAsync(control, cancellationToken);
                            int read = await decompressor.ReadAsync(buffer.AsMemory(), cancellationToken);
                            if (read == 0)
                                break;
                            if (written > chunk.UncompressedSize - read)
                                throw new InvalidDataException($"Chunk '{chunk.Id}' exceeds its declared uncompressed size.");
                            if (chunk.Offset < 0 || chunk.Offset > entry.Size || written + read > entry.Size - chunk.Offset)
                                throw new InvalidDataException($"Chunk '{chunk.Id}' exceeds the output bounds for '{entry.File}'.");

                            await output.WriteAsync(buffer.AsMemory(0, read), cancellationToken);
                            hash.AppendData(buffer, 0, read);
                            written += read;
                        }

                        if (written != chunk.UncompressedSize)
                            throw new InvalidDataException($"Uncompressed size mismatch for chunk '{chunk.Id}'. Expected {chunk.UncompressedSize}, got {written}.");

                        string actualChunkMd5 = Convert.ToHexString(hash.GetHashAndReset()).ToLowerInvariant();
                        if (!string.IsNullOrWhiteSpace(chunk.UncompressedMd5) &&
                            !actualChunkMd5.Equals(chunk.UncompressedMd5, StringComparison.OrdinalIgnoreCase))
                            throw new InvalidDataException($"Uncompressed MD5 mismatch for chunk '{chunk.Id}'.");
                    }

                    await output.FlushAsync(cancellationToken);
                    if (output.Length != entry.Size)
                        throw new InvalidDataException($"Reconstructed file size mismatch for '{entry.File}'.");

                    output.Position = 0;
                    string actualFileMd5 = Convert.ToHexString(await ComputeMd5Async(output, cancellationToken, control)).ToLowerInvariant();
                    if (!string.IsNullOrWhiteSpace(entry.Md5) &&
                        !actualFileMd5.Equals(entry.Md5, StringComparison.OrdinalIgnoreCase))
                        throw new InvalidDataException($"Reconstructed file MD5 mismatch for '{entry.File}'.");
                }

                cancellationToken.ThrowIfCancellationRequested();
                File.Move(temporaryPath, outputPath, true);
                extracted++;
                onFileProcessed();
            }
            catch (OperationCanceledException)
            {
                TryDelete(temporaryPath);
                throw;
            }
            catch (Exception ex)
            {
                TryDelete(temporaryPath);
                failed++;
                onFileProcessed();
                Logger.Error(ex, "Sophon chunk reconstruction failed for {File}", entry.File);
            }
        }

        return new SophonExtractResult(extracted, failed, skipped);
    }

    private static async Task<SophonExtractResult> ExtractPatchArtifactsAsync(
        IReadOnlyCollection<SophonPatchArtifact> artifacts,
        ChunkStore store,
        string root,
        CancellationToken cancellationToken,
        Action onFileProcessed,
        SophonExtractionControl? control)
    {
        var validatedChunks = new Dictionary<string, (long Size, string Md5)>(StringComparer.OrdinalIgnoreCase);
        int extracted = 0;
        int failed = 0;
        int skipped = 0;

        foreach (SophonPatchArtifact artifact in artifacts)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await WaitIfPausedAsync(control, cancellationToken);
            SophonPatch patch = artifact.Patch;
            string chunkPath = store.GetChunkPath(patch.Id);

            if (!File.Exists(chunkPath))
            {
                skipped++;
                onFileProcessed();
                continue;
            }

            string? temporaryPath = null;

            try
            {
                if (validatedChunks.TryGetValue(patch.Id, out var prior))
                {
                    if (prior.Size != patch.PatchFileSize ||
                        !prior.Md5.Equals(patch.PatchFileMd5 ?? string.Empty, StringComparison.OrdinalIgnoreCase))
                    {
                        throw new InvalidDataException($"The manifest contains conflicting physical chunk metadata for '{patch.Id}'.");
                    }
                }
                else
                {
                    await ValidatePatchChunkAsync(patch, store, cancellationToken, control);
                    validatedChunks.Add(patch.Id, (patch.PatchFileSize, patch.PatchFileMd5 ?? string.Empty));
                }

                await using FileStream input = store.OpenChunk(patch.Id);
                if (patch.PatchOffset < 0 ||
                    patch.PatchLength <= 0 ||
                    patch.PatchOffset > input.Length ||
                    patch.PatchLength > input.Length - patch.PatchOffset)
                {
                    throw new InvalidDataException(
                        $"Patch segment is outside physical chunk '{patch.Id}': " +
                        $"offset={patch.PatchOffset}, length={patch.PatchLength}, chunkSize={input.Length}.");
                }

                string outputRelativePath = artifact.OutputFile;
                bool validateRawNewFile = false;

                if (artifact.IsNewFile)
                {
                    input.Position = patch.PatchOffset;
                    int prefixLength = (int)Math.Min((long)HdiffSignature.Length, patch.PatchLength);
                    byte[] prefix = new byte[prefixLength];
                    await ReadExactlyAsync(input, prefix, cancellationToken);
                    bool isHdiff = prefixLength == HdiffSignature.Length &&
                        prefix.AsSpan().SequenceEqual(HdiffSignature);

                    if (isHdiff)
                    {
                        outputRelativePath = artifact.TargetFile + ".hdiff";
                    }
                    else
                    {
                        validateRawNewFile = true;
                    }
                }

                string outputPath = GetSafeOutputPath(root, outputRelativePath);
                temporaryPath = outputPath + ".sophon.tmp";
                Directory.CreateDirectory(Path.GetDirectoryName(outputPath)!);
                TryDelete(temporaryPath);

                await using (var output = new FileStream(
                    temporaryPath,
                    FileMode.Create,
                    FileAccess.Write,
                    FileShare.None,
                    BufferSize,
                    FileOptions.Asynchronous | FileOptions.SequentialScan))
                {
                    long copied = await CopySegmentAsync(
                        input, output, patch.PatchOffset, patch.PatchLength, cancellationToken, control);
                    if (copied != patch.PatchLength)
                    {
                        throw new InvalidDataException(
                            $"Patch segment length mismatch for '{outputRelativePath}'. " +
                            $"Expected {patch.PatchLength}, got {copied}.");
                    }

                    await output.FlushAsync(cancellationToken);
                }

                if (validateRawNewFile)
                    await ValidateNewFileAsync(artifact, temporaryPath, cancellationToken, control);

                cancellationToken.ThrowIfCancellationRequested();
                File.Move(temporaryPath, outputPath, true);
                extracted++;
                onFileProcessed();
                temporaryPath = null;
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                failed++;
                onFileProcessed();
                Logger.Error(ex, "Sophon LDiff extraction failed for {File}", artifact.OutputFile);
            }
            finally
            {
                if (temporaryPath is not null)
                    TryDelete(temporaryPath);
            }
        }

        return new SophonExtractResult(extracted, failed, skipped);
    }

    private static async Task ValidateChunkAsync(
        SophonChunk chunk,
        ChunkStore store,
        CancellationToken cancellationToken,
        SophonExtractionControl? control)
    {
        await using FileStream stream = store.OpenChunk(chunk.Id);
        if (chunk.CompressedSize > 0 && stream.Length != chunk.CompressedSize)
            throw new InvalidDataException($"Compressed size mismatch for chunk '{chunk.Id}'.");

        if (!string.IsNullOrWhiteSpace(chunk.CompressedMd5))
        {
            string actual = Convert.ToHexString(await ComputeMd5Async(stream, cancellationToken, control)).ToLowerInvariant();
            if (!actual.Equals(chunk.CompressedMd5, StringComparison.OrdinalIgnoreCase))
                throw new InvalidDataException($"Compressed MD5 mismatch for chunk '{chunk.Id}'.");
        }
    }

    private static async Task ValidatePatchChunkAsync(
        SophonPatch patch,
        ChunkStore store,
        CancellationToken cancellationToken,
        SophonExtractionControl? control)
    {
        await using FileStream stream = store.OpenChunk(patch.Id);
        if (patch.PatchFileSize > 0 && stream.Length != patch.PatchFileSize)
        {
            throw new InvalidDataException(
                $"Physical LDiff chunk size mismatch for '{patch.Id}'. Expected {patch.PatchFileSize}, got {stream.Length}.");
        }

        if (!string.IsNullOrWhiteSpace(patch.PatchFileMd5))
        {
            string actual = Convert.ToHexString(await ComputeMd5Async(stream, cancellationToken, control)).ToLowerInvariant();
            if (!actual.Equals(patch.PatchFileMd5, StringComparison.OrdinalIgnoreCase))
                throw new InvalidDataException($"Physical LDiff chunk MD5 mismatch for '{patch.Id}'.");
        }
    }

    private static async Task ValidateNewFileAsync(
        SophonPatchArtifact artifact,
        string temporaryPath,
        CancellationToken cancellationToken,
        SophonExtractionControl? control)
    {
        await using var stream = new FileStream(
            temporaryPath,
            FileMode.Open,
            FileAccess.Read,
            FileShare.Read,
            BufferSize,
            FileOptions.Asynchronous | FileOptions.SequentialScan);

        if (stream.Length != artifact.TargetSize)
        {
            throw new InvalidDataException(
                $"New-file size mismatch for '{artifact.TargetFile}'. Expected {artifact.TargetSize}, got {stream.Length}.");
        }

        if (!string.IsNullOrWhiteSpace(artifact.TargetMd5))
        {
            string actual = Convert.ToHexString(await ComputeMd5Async(stream, cancellationToken, control)).ToLowerInvariant();
            if (!actual.Equals(artifact.TargetMd5, StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidDataException(
                    $"New-file MD5 mismatch for '{artifact.TargetFile}'. Expected {artifact.TargetMd5}, got {actual}.");
            }
        }
    }

    private static async Task<long> CopySegmentAsync(
        FileStream input,
        Stream output,
        long offset,
        long length,
        CancellationToken cancellationToken,
        SophonExtractionControl? control)
    {
        input.Position = offset;
        byte[] buffer = new byte[BufferSize];
        long remaining = length;
        long copied = 0;

        while (remaining > 0)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await WaitIfPausedAsync(control, cancellationToken);
            int requested = (int)Math.Min(buffer.Length, remaining);
            int read = await input.ReadAsync(buffer.AsMemory(0, requested), cancellationToken);
            if (read == 0)
                break;

            await output.WriteAsync(buffer.AsMemory(0, read), cancellationToken);
            copied += read;
            remaining -= read;
        }

        return copied;
    }

    private static async Task<byte[]> ComputeMd5Async(
        Stream stream,
        CancellationToken cancellationToken,
        SophonExtractionControl? control)
    {
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.MD5);
        byte[] buffer = new byte[BufferSize];
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await WaitIfPausedAsync(control, cancellationToken);
            int read = await stream.ReadAsync(buffer.AsMemory(), cancellationToken);
            if (read == 0)
                break;

            hash.AppendData(buffer, 0, read);
        }

        return hash.GetHashAndReset();
    }

    private static Task WaitIfPausedAsync(
        SophonExtractionControl? control,
        CancellationToken cancellationToken) =>
        control?.WaitIfPausedAsync(cancellationToken) ?? Task.CompletedTask;

    private static async Task ReadExactlyAsync(
        Stream stream,
        Memory<byte> buffer,
        CancellationToken cancellationToken)
    {
        int totalRead = 0;
        while (totalRead < buffer.Length)
        {
            int read = await stream.ReadAsync(buffer[totalRead..], cancellationToken);
            if (read == 0)
                throw new EndOfStreamException("Unexpected end of LDiff segment while reading its signature.");
            totalRead += read;
        }
    }

    private static string GetSafeOutputPath(string root, string relativePath)
    {
        string fullRoot = Path.GetFullPath(root);
        string fullPath = Path.GetFullPath(Path.Combine(fullRoot, relativePath));
        string prefix = fullRoot.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar) + Path.DirectorySeparatorChar;
        if (!fullPath.StartsWith(prefix, StringComparison.OrdinalIgnoreCase) &&
            !fullPath.Equals(fullRoot, StringComparison.OrdinalIgnoreCase))
            throw new InvalidDataException($"Invalid Sophon output path: {relativePath}");
        return fullPath;
    }

    private static string NormalizePath(string path) =>
        path.Replace('\\', '/').TrimStart('/');

    private static void TryDelete(string path)
    {
        try
        {
            if (File.Exists(path))
                File.Delete(path);
        }
        catch {}
    }

}
