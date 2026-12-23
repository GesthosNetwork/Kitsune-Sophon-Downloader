namespace KitsuneSophonDownloader.Services;

public enum DownloadErrorType
{
    Unknown,
    NotFound,
    Unauthorized,
    Forbidden,
    RateLimited,
    ServerError,
    NetworkError,
    Timeout,
    InvalidUrl,
    ProcessError,
    Cancelled
}

public sealed class DownloadException(
    DownloadErrorType errorType,
    string message,
    string url,
    int? httpStatusCode = null,
    string? fileName = null,
    int? processExitCode = null,
    Exception? innerException = null)
    : Exception(message, innerException)
{
    public DownloadErrorType ErrorType { get; } = errorType;
    public int? HttpStatusCode { get; } = httpStatusCode;
    public string Url { get; } = url;
    public string? FileName { get; } = fileName;
    public int? ProcessExitCode { get; } = processExitCode;
}

public class DownloadProgressInfo
{
    public long BytesReceived { get; set; }
    public long? TotalBytes { get; set; }
    public double? Percent { get; set; }
    public long? SpeedBytesPerSecond { get; set; }
    public TimeSpan? Eta { get; set; }
    public string? FileName { get; set; }
    public int FileIndex { get; set; }
    public int FileCount { get; set; }
}

public sealed class DownloadService : IDisposable
{
    private const int BufferSize = 1024 * 1024;
    private const int MaxRetryCount = 3;
    private const long MinimumParallelDownloadSize = 2L * 1024 * 1024;
    private const long MinimumRangeSegmentSize = 1024L * 1024;
    private static readonly Logger Logger = LogManager.GetCurrentClassLogger();
    private static readonly JsonSerializerOptions RangeStateJsonOptions = new()
    {
        PropertyNameCaseInsensitive = true,
        WriteIndented = false
    };

    private readonly HttpClient _http;
    private readonly object _stateLock = new();
    private readonly object _aggregateLock = new();
    private readonly Dictionary<int, long> _legacyFileInitialBytes = new();
    private readonly Dictionary<int, long> _legacyFileTotalBytes = new();
    private readonly Dictionary<int, RemoteResourceInfo> _remoteResources = new();
    private TaskCompletionSource<bool> _resumeSource = CreateCompletedSource();
    private CancellationTokenSource? _activeCancellationSource;
    private string _logJobId = "n/a";
    private string _logJobTitle = "n/a";
    private bool _isPaused;
    private bool _disposed;
    private long _legacyCompletedAvailableBytes;
    private long _legacyCompletedTransferredBytes;
    private long _legacyKnownTotalBytes;
    private bool _legacyAllTotalsKnown;
    private int _legacyExpectedFileCount;
    private long _lastRangeProgressTick;
    private readonly UnifiedTransferMetrics _transferMetrics = new();

    public DownloadService()
    {
        AppSettings settings = AppSettingsStore.Load();
        _http = new HttpClient(NetworkClient.CreateHandler(settings))
        {
            Timeout = Timeout.InfiniteTimeSpan
        };
    }

    public bool IsPaused
    {
        get
        {
            lock (_stateLock)
                return _isPaused;
        }
    }

    private string JobContext => $"Job={_logJobId}; Title=\"{_logJobTitle}\"";

    public void SetLogContext(string jobId, string jobTitle)
    {
        _logJobId = string.IsNullOrWhiteSpace(jobId) ? "n/a" : jobId;
        _logJobTitle = string.IsNullOrWhiteSpace(jobTitle) ? "n/a" : jobTitle;
    }

    public void Pause()
    {
        ThrowIfDisposed();

        lock (_stateLock)
        {
            if (_isPaused)
                return;

            _isPaused = true;
            _resumeSource = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        Logger.Info($"Legacy download paused. {JobContext}");
    }

    public void Cancel()
    {
        if (_disposed)
            return;

        try { _activeCancellationSource?.Cancel(); }
        catch (Exception ex)
        {
            Logger.Debug(ex, $"Legacy download cancellation failed. {JobContext}");
        }

        Resume();
    }

    public void Resume()
    {
        if (_disposed)
            return;

        TaskCompletionSource<bool>? source;

        lock (_stateLock)
        {
            if (!_isPaused)
                return;

            _isPaused = false;
            source = _resumeSource;
            _resumeSource = CreateCompletedSource();
        }

        source.TrySetResult(true);
        Logger.Info($"Legacy download resumed. {JobContext}");
    }

    public async Task DownloadAllAsync(
        List<string> urls,
        string destFolder,
        IProgress<DownloadProgressInfo> progress,
        CancellationToken ct)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(urls);
        ArgumentNullException.ThrowIfNull(progress);

        if (string.IsNullOrWhiteSpace(destFolder))
            throw new ArgumentException("Destination folder cannot be empty.", nameof(destFolder));

        using var linkedCancellation = CancellationTokenSource.CreateLinkedTokenSource(ct);
        lock (_stateLock)
            _activeCancellationSource = linkedCancellation;
        ct = linkedCancellation.Token;

        try
        {
            Directory.CreateDirectory(destFolder);
            ResetAggregateLegacyMetrics();
            await PrepareLegacyAggregateTotalsAsync(urls, ct);
            Logger.Info($"Legacy native download started. {JobContext}; Files={urls.Count:N0}; Destination={destFolder}");

            for (int i = 0; i < urls.Count; i++)
            {
                ct.ThrowIfCancellationRequested();
                await WaitIfPausedAsync(ct);

                string url = urls[i];
                string fileName = GetFileName(url);
                string finalPath = Path.Combine(destFolder, fileName);
                int currentIndex = i + 1;
                long? totalBytes = _remoteResources.TryGetValue(currentIndex, out RemoteResourceInfo? remote)
                    ? remote.TotalBytes
                    : null;

                Logger.Info($"Preparing file {currentIndex}/{urls.Count}: {fileName}");

                bool hasPreviousEngineState = File.Exists(finalPath + ".aria2");
                if (File.Exists(finalPath) && !hasPreviousEngineState &&
                    totalBytes.HasValue && new FileInfo(finalPath).Length == totalBytes.Value)
                {
                    long existingSize = new FileInfo(finalPath).Length;
                    Logger.Info($"Skipping existing file: {fileName} ({existingSize:N0} bytes)");
                    BeginLegacyFile(currentIndex, existingSize, existingSize);
                    ReportLegacyAggregateProgress(fileName, currentIndex, urls.Count, existingSize, existingSize, 100, progress, true);
                    CommitLegacyFile(currentIndex, existingSize, existingSize);
                    continue;
                }

                if (File.Exists(finalPath))
                {
                    Logger.Warn($"Removing incomplete legacy output from an earlier version: {finalPath}");
                    TryDeleteFile(finalPath);
                }

                TryDeleteFile(finalPath + ".aria2");
                BeginLegacyFile(currentIndex, 0, totalBytes.GetValueOrDefault(0));
                await DownloadOneWithNativeHttpAsync(
                    url,
                    finalPath,
                    currentIndex,
                    urls.Count,
                    progress,
                    remote ?? new RemoteResourceInfo(),
                    ct);
            }

            Logger.Info($"Legacy native download completed successfully. {JobContext}");
        }
        catch (OperationCanceledException)
        {
            Logger.Info($"Legacy download cancelled. {JobContext}");
            throw;
        }
        catch (Exception ex)
        {
            Logger.Error(ex, $"Legacy native download failed. {JobContext}");
            throw;
        }
        finally
        {
            lock (_stateLock)
            {
                if (ReferenceEquals(_activeCancellationSource, linkedCancellation))
                    _activeCancellationSource = null;
            }

            Resume();
        }
    }

    private async Task PrepareLegacyAggregateTotalsAsync(
        IReadOnlyList<string> urls,
        CancellationToken ct)
    {
        _remoteResources.Clear();
        _legacyExpectedFileCount = urls.Count;

        AppSettings settings = AppSettingsStore.Load();
        int probeConcurrency = Math.Clamp(Math.Min(settings.Threads, settings.MaxHttpHandle), 1, 16);
        using var probeSemaphore = new SemaphoreSlim(probeConcurrency, probeConcurrency);

        var probeTasks = urls.Select(async (url, index) =>
        {
            await probeSemaphore.WaitAsync(ct);
            try
            {
                await WaitIfPausedAsync(ct);
                RemoteResourceInfo remote = await ProbeRemoteResourceAsync(url, ct);
                return (Index: index + 1, Remote: remote);
            }
            finally
            {
                probeSemaphore.Release();
            }
        }).ToArray();

        var probeResults = await Task.WhenAll(probeTasks);
        bool allKnown = true;
        long knownTotal = 0;

        foreach (var result in probeResults)
        {
            _remoteResources[result.Index] = result.Remote;
            _legacyFileTotalBytes[result.Index] = result.Remote.TotalBytes.GetValueOrDefault(0);

            if (result.Remote.TotalBytes is > 0)
                knownTotal = SaturatingAdd(knownTotal, result.Remote.TotalBytes.Value);
            else
                allKnown = false;
        }

        lock (_aggregateLock)
        {
            _legacyKnownTotalBytes = knownTotal;
            _legacyAllTotalsKnown = allKnown && urls.Count > 0;
            _transferMetrics.SetTotalBytes(_legacyAllTotalsKnown ? _legacyKnownTotalBytes : 0);
        }
    }

    private async Task<RemoteResourceInfo> ProbeRemoteResourceAsync(string url, CancellationToken ct)
    {
        ThrowIfDisposed();

        try
        {
            using var request = new HttpRequestMessage(HttpMethod.Get, url);
            request.Headers.Range = new RangeHeaderValue(0, 0);

            using HttpResponseMessage response = await _http.SendAsync(
                request,
                HttpCompletionOption.ResponseHeadersRead,
                ct);

            if (response.StatusCode == HttpStatusCode.PartialContent)
            {
                long? total = response.Content.Headers.ContentRange?.Length;
                bool validRange = response.Content.Headers.ContentRange?.From == 0 &&
                                  response.Content.Headers.ContentRange?.To == 0;

                if (total is null)
                    return await ProbeRemoteResourceWithHeadAsync(url, ct);

                return new RemoteResourceInfo
                {
                    TotalBytes = total,
                    SupportsRanges = validRange && total is > 0,
                    ETag = response.Headers.ETag?.ToString(),
                    LastModified = response.Content.Headers.LastModified
                };
            }

            if (response.StatusCode == HttpStatusCode.OK)
            {
                long? totalBytes = response.Content.Headers.ContentLength;
                RemoteResourceInfo head = new();
                if (totalBytes is null)
                {
                    response.Dispose();
                    head = await ProbeRemoteResourceWithHeadAsync(url, ct);
                }

                return new RemoteResourceInfo
                {
                    TotalBytes = totalBytes ?? head.TotalBytes,
                    SupportsRanges = false,
                    ETag = response.Headers.ETag?.ToString() ?? head.ETag,
                    LastModified = response.Content.Headers.LastModified ?? head.LastModified
                };
            }

            if (response.StatusCode == HttpStatusCode.RequestedRangeNotSatisfiable &&
                response.Content.Headers.ContentRange?.Length == 0)
            {
                return new RemoteResourceInfo { TotalBytes = 0, SupportsRanges = false };
            }

            if (response.StatusCode is HttpStatusCode.MethodNotAllowed or HttpStatusCode.NotImplemented)
                return await ProbeRemoteResourceWithHeadAsync(url, ct);

            throw CreateHttpDownloadException(url, response.StatusCode);
        }
        catch (TaskCanceledException ex) when (!ct.IsCancellationRequested)
        {
            Logger.Warn(ex, $"Range capability probe timed out. Trying HEAD instead: {url}");
            return await ProbeRemoteResourceWithHeadAsync(url, ct);
        }
        catch (HttpRequestException ex)
        {
            Logger.Warn(ex, $"Range capability probe failed. Trying HEAD instead: {url}");
            return await ProbeRemoteResourceWithHeadAsync(url, ct);
        }
    }

    private async Task<RemoteResourceInfo> ProbeRemoteResourceWithHeadAsync(string url, CancellationToken ct)
    {
        try
        {
            using var request = new HttpRequestMessage(HttpMethod.Head, url);
            using HttpResponseMessage response = await _http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct);

            if (response.IsSuccessStatusCode)
            {
                return new RemoteResourceInfo
                {
                    TotalBytes = response.Content.Headers.ContentLength,
                    SupportsRanges = response.Headers.AcceptRanges.Any(range =>
                        string.Equals(range, "bytes", StringComparison.OrdinalIgnoreCase)),
                    ETag = response.Headers.ETag?.ToString(),
                    LastModified = response.Content.Headers.LastModified
                };
            }

            Logger.Debug($"Remote metadata HEAD returned HTTP {(int)response.StatusCode}; download will continue without the unavailable metadata: {url}");
            return new RemoteResourceInfo();
        }
        catch (TaskCanceledException ex) when (!ct.IsCancellationRequested)
        {
            Logger.Warn(ex, $"Remote metadata HEAD request timed out: {url}");
        }
        catch (HttpRequestException ex)
        {
            Logger.Warn(ex, $"Remote metadata HEAD request failed: {url}");
        }

        return new RemoteResourceInfo();
    }

    private async Task DownloadOneWithNativeHttpAsync(
        string url,
        string finalPath,
        int fileIndex,
        int fileCount,
        IProgress<DownloadProgressInfo> progress,
        RemoteResourceInfo remote,
        CancellationToken ct)
    {
        ThrowIfDisposed();
        await WaitIfPausedAsync(ct);
        string fileName = Path.GetFileName(finalPath);
        string? directory = Path.GetDirectoryName(finalPath);
        if (!string.IsNullOrWhiteSpace(directory))
            Directory.CreateDirectory(directory);

        long? totalBytes = remote.TotalBytes;
        if (totalBytes is > 0)
            RegisterLegacyFileTotal(fileIndex, totalBytes.Value);

        string temporaryPath = finalPath + ".tmp";
        Logger.Info($"Legacy remote file: {fileName}; Size={(totalBytes.HasValue ? $"{totalBytes.Value:N0} bytes" : "unknown")}; Range={remote.SupportsRanges}");

        AppSettings settings = AppSettingsStore.Load();
        int workerCount = string.Equals(settings.DownloadMode, "Sequential", StringComparison.OrdinalIgnoreCase)
            ? 1
            : Math.Clamp(Math.Min(settings.Threads, settings.MaxHttpHandle), 1, 32);
        long networkTransferredBytes = 0;
        Action<long> addTransferredBytes = value => Interlocked.Add(ref networkTransferredBytes, value);
        Func<long> getTransferredBytes = () => Interlocked.Read(ref networkTransferredBytes);

        long minimumParallelSize = Math.Max(MinimumParallelDownloadSize, MinimumRangeSegmentSize * 2);
        bool hasLegacySingleStreamPartial = File.Exists(temporaryPath) &&
            new FileInfo(temporaryPath).Length > 0 && !File.Exists(temporaryPath + ".ranges.json");

        if (remote.SupportsRanges && totalBytes is > 0 && totalBytes.Value >= minimumParallelSize &&
            workerCount > 1 && !hasLegacySingleStreamPartial)
        {
            try
            {
                await DownloadFileByRangesAsync(url, finalPath, temporaryPath, fileName, fileIndex, fileCount,
                    progress, remote, totalBytes.Value, workerCount, settings.SpeedLimitKbps, addTransferredBytes, getTransferredBytes, ct);
                return;
            }
            catch (RangeNotSupportedException ex)
            {
                Logger.Warn(ex, $"Legacy server stopped honoring HTTP Range. Falling back to single-stream HTTP: {fileName}");
                RemoteResourceInfo refreshed = await ProbeRemoteResourceAsync(url, ct);
                var fallbackResource = new RemoteResourceInfo
                {
                    TotalBytes = refreshed.TotalBytes ?? remote.TotalBytes,
                    SupportsRanges = false,
                    ETag = refreshed.ETag,
                    LastModified = refreshed.LastModified
                };

                await DownloadFileBySingleStreamAsync(url, finalPath, temporaryPath, fileName, fileIndex, fileCount,
                    progress, fallbackResource, settings.SpeedLimitKbps, addTransferredBytes, getTransferredBytes, ct);
                return;
            }
        }

        await DownloadFileBySingleStreamAsync(url, finalPath, temporaryPath, fileName, fileIndex, fileCount,
            progress, remote, settings.SpeedLimitKbps, addTransferredBytes, getTransferredBytes, ct);
    }

    private async Task DownloadFileByRangesAsync(
        string url,
        string finalPath,
        string temporaryPath,
        string fileName,
        int fileIndex,
        int fileCount,
        IProgress<DownloadProgressInfo> progress,
        RemoteResourceInfo remote,
        long totalBytes,
        int workerCount,
        int speedLimitKbps,
        Action<long> addTransferredBytes,
        Func<long> getTransferredBytes,
        CancellationToken ct)
    {
        long segmentCountLong = Math.Min(workerCount, Math.Max(1, totalBytes / MinimumRangeSegmentSize));
        int segmentCount = (int)Math.Max(1, segmentCountLong);
        long segmentSize = (totalBytes + segmentCount - 1) / segmentCount;
        string statePath = temporaryPath + ".ranges.json";

        RangeDownloadState? state = LoadRangeDownloadState(statePath);
        bool stateValid = state is not null &&
            HasReliableValidator(remote) &&
            File.Exists(temporaryPath) &&
            new FileInfo(temporaryPath).Length == totalBytes &&
            string.Equals(state.Url, url, StringComparison.Ordinal) &&
            state.TotalBytes == totalBytes &&
            state.SegmentSize == segmentSize &&
            state.SegmentCount == segmentCount &&
            string.Equals(state.ETag ?? string.Empty, remote.ETag ?? string.Empty, StringComparison.Ordinal) &&
            state.LastModified == remote.LastModified;

        if (!stateValid)
        {
            TryDeleteFile(temporaryPath);
            TryDeleteFile(statePath);
            state = new RangeDownloadState
            {
                Url = url,
                TotalBytes = totalBytes,
                SegmentSize = segmentSize,
                SegmentCount = segmentCount,
                ETag = remote.ETag,
                LastModified = remote.LastModified
            };
        }

        state!.CompletedSegments ??= [];
        state.CompletedSegments = state.CompletedSegments
            .Where(index => index >= 0 && index < segmentCount)
            .Distinct()
            .OrderBy(index => index)
            .ToList();

        await using var output = new FileStream(
            temporaryPath,
            FileMode.OpenOrCreate,
            FileAccess.ReadWrite,
            FileShare.ReadWrite,
            BufferSize,
            FileOptions.Asynchronous | FileOptions.RandomAccess);

        if (!stateValid || output.Length != totalBytes)
        {
            output.SetLength(0);
            output.SetLength(totalBytes);
        }

        SaveRangeDownloadState(statePath, state);

        var completedSet = new HashSet<int>(state.CompletedSegments);
        var segmentBytes = new ConcurrentDictionary<int, long>();
        long resumedBytes = 0;

        for (int segmentIndex = 0; segmentIndex < segmentCount; segmentIndex++)
        {
            if (!completedSet.Contains(segmentIndex))
                continue;

            long start = segmentIndex * segmentSize;
            long end = Math.Min(totalBytes - 1, start + segmentSize - 1);
            long length = end - start + 1;
            segmentBytes[segmentIndex] = length;
            resumedBytes = SaturatingAdd(resumedBytes, length);
        }

        SetLegacyFileInitialBytes(fileIndex, resumedBytes);
        var rateLimiter = new DownloadRateLimiter(Math.Max(0, speedLimitKbps) * 1024L);
        object stateLock = new();
        ReportLegacyAggregateProgress(fileName, fileIndex, fileCount, resumedBytes, totalBytes, CalculatePercent(resumedBytes, totalBytes), progress, true);

        var downloadTasks = new List<Task>(segmentCount);
        for (int segmentIndex = 0; segmentIndex < segmentCount; segmentIndex++)
        {
            if (completedSet.Contains(segmentIndex))
                continue;

            int currentSegmentIndex = segmentIndex;
            long start = currentSegmentIndex * segmentSize;
            long end = Math.Min(totalBytes - 1, start + segmentSize - 1);
            downloadTasks.Add(DownloadRangeSegmentWithRetryAsync(
                url, fileName, currentSegmentIndex, start, end, totalBytes,
                remote, output, statePath, state, stateLock, segmentBytes,
                rateLimiter, addTransferredBytes, available => ReportLegacyRangeProgress(
                fileName, fileIndex, fileCount, available, totalBytes, getTransferredBytes(), progress, false), ct));
        }

        await Task.WhenAll(downloadTasks);
        ct.ThrowIfCancellationRequested();
        await output.FlushAsync(ct);
        output.Flush(true);

        long finalSize = new FileInfo(temporaryPath).Length;
        if (finalSize != totalBytes || state.CompletedSegments.Count != segmentCount)
        {
            throw new DownloadException(DownloadErrorType.ProcessError,
                $"The downloaded file is incomplete. Expected {totalBytes:N0} bytes, got {finalSize:N0} bytes.", url, fileName: fileName);
        }

        File.Move(temporaryPath, finalPath, true);
        TryDeleteFile(statePath);
        long actualTransferredBytes = getTransferredBytes();
        ReportLegacyAggregateProgress(fileName, fileIndex, fileCount, totalBytes, totalBytes, 100, progress, true, actualTransferredBytes);
        CommitLegacyFile(fileIndex, totalBytes, totalBytes, actualTransferredBytes);
        Logger.Info($"Legacy ranged download completed: {fileName}; Bytes={totalBytes:N0}; Segments={segmentCount}; Resumed={resumedBytes:N0}");
    }

    private async Task DownloadRangeSegmentWithRetryAsync(
        string url,
        string fileName,
        int segmentIndex,
        long start,
        long end,
        long totalBytes,
        RemoteResourceInfo remote,
        FileStream output,
        string statePath,
        RangeDownloadState state,
        object stateLock,
        ConcurrentDictionary<int, long> segmentBytes,
        DownloadRateLimiter rateLimiter,
        Action<long> addTransferredBytes,
        Action<long> reportAvailable,
        CancellationToken ct)
    {
        long expectedLength = end - start + 1;
        Exception? lastException = null;

        for (int attempt = 1; attempt <= MaxRetryCount; attempt++)
        {
            ct.ThrowIfCancellationRequested();
            await WaitIfPausedAsync(ct);
            segmentBytes[segmentIndex] = 0;
            reportAvailable(segmentBytes.Values.Sum());

            try
            {
                using var request = new HttpRequestMessage(HttpMethod.Get, url);
                request.Headers.Range = new RangeHeaderValue(start, end);
                ApplyIfRangeValidator(request, remote);

                using HttpResponseMessage response = await _http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct);

                if (response.StatusCode != HttpStatusCode.PartialContent)
                {
                    if (response.StatusCode is HttpStatusCode.OK or HttpStatusCode.RequestedRangeNotSatisfiable)
                        throw new RangeNotSupportedException("The server did not honor the requested byte range.");

                    throw CreateHttpDownloadException(url, response.StatusCode);
                }

                ContentRangeHeaderValue? contentRange = response.Content.Headers.ContentRange;
                if (contentRange is null || contentRange.From != start || contentRange.To != end || contentRange.Length != totalBytes)
                    throw new RangeNotSupportedException($"The server returned an invalid byte range for segment {segmentIndex + 1}.");

                if (response.Content.Headers.ContentLength is long contentLength && contentLength != expectedLength)
                    throw new RangeNotSupportedException($"The server returned an unexpected size for segment {segmentIndex + 1}.");

                await using Stream input = await response.Content.ReadAsStreamAsync(ct);
                byte[] buffer = new byte[BufferSize];
                long received = 0;
                long position = start;

                while (true)
                {
                    ct.ThrowIfCancellationRequested();
                    await WaitIfPausedAsync(ct);

                    int read = await input.ReadAsync(buffer.AsMemory(0, buffer.Length), ct);
                    if (read == 0)
                        break;

                    if (received + read > expectedLength)
                        throw new InvalidDataException($"Segment {segmentIndex + 1} exceeded its requested byte range.");

                    await rateLimiter.WaitAsync(read, ct);
                    await RandomAccess.WriteAsync(output.SafeFileHandle, buffer.AsMemory(0, read), position, ct);

                    received += read;
                    position += read;
                    segmentBytes[segmentIndex] = received;
                    addTransferredBytes(read);

                    long available = segmentBytes.Values.Sum();
                    reportAvailable(available);
                }

                if (received != expectedLength)
                    throw new EndOfStreamException($"Segment {segmentIndex + 1} ended early. Expected {expectedLength:N0} bytes, received {received:N0} bytes.");

                RandomAccess.FlushToDisk(output.SafeFileHandle);
                lock (stateLock)
                {
                    if (!state.CompletedSegments.Contains(segmentIndex))
                        state.CompletedSegments.Add(segmentIndex);
                    state.CompletedSegments.Sort();
                    SaveRangeDownloadState(statePath, state);
                }

                segmentBytes[segmentIndex] = expectedLength;
                reportAvailable(segmentBytes.Values.Sum());
                return;
            }
            catch (OperationCanceledException) { throw; }
            catch (RangeNotSupportedException) { throw; }
            catch (Exception ex)
            {
                lastException = ex;
                segmentBytes[segmentIndex] = 0;
                reportAvailable(segmentBytes.Values.Sum());
                Logger.Warn(ex, $"Legacy range segment failed. File={fileName}; Segment={segmentIndex + 1}; Attempt={attempt}/{MaxRetryCount}");

                if (attempt < MaxRetryCount)
                    await Task.Delay(TimeSpan.FromSeconds(Math.Pow(2, attempt - 1)), ct);
            }
        }

        throw new IOException($"Failed to download segment {segmentIndex + 1} of '{fileName}'.", lastException);
    }

    private async Task DownloadFileBySingleStreamAsync(
        string url,
        string finalPath,
        string temporaryPath,
        string fileName,
        int fileIndex,
        int fileCount,
        IProgress<DownloadProgressInfo> progress,
        RemoteResourceInfo remote,
        int speedLimitKbps,
        Action<long> addTransferredBytes,
        Func<long> getTransferredBytes,
        CancellationToken ct)
    {
        Exception? lastException = null;

        for (int attempt = 1; attempt <= MaxRetryCount; attempt++)
        {
            try
            {
                await DownloadFileBySingleStreamAttemptAsync(url, finalPath, temporaryPath, fileName, fileIndex, fileCount,
                    progress, remote, speedLimitKbps, addTransferredBytes, getTransferredBytes, ct);
                return;
            }
            catch (OperationCanceledException) { throw; }
            catch (DownloadException ex) when (ex.HttpStatusCode is int status &&
                status is >= 400 and < 500 && status is not 408 and not 429) { throw; }
            catch (Exception ex)
            {
                lastException = ex;
                Logger.Warn(ex, $"Legacy single-stream download failed. File={fileName}; Attempt={attempt}/{MaxRetryCount}");

                if (attempt < MaxRetryCount)
                    await Task.Delay(TimeSpan.FromSeconds(Math.Pow(2, attempt - 1)), ct);
            }
        }

        throw new IOException($"Failed to download '{fileName}' after {MaxRetryCount} attempts.", lastException);
    }

    private async Task DownloadFileBySingleStreamAttemptAsync(
        string url,
        string finalPath,
        string temporaryPath,
        string fileName,
        int fileIndex,
        int fileCount,
        IProgress<DownloadProgressInfo> progress,
        RemoteResourceInfo remote,
        int speedLimitKbps,
        Action<long> addTransferredBytes,
        Func<long> getTransferredBytes,
        CancellationToken ct)
    {
        await WaitIfPausedAsync(ct);
        TryDeleteFile(temporaryPath + ".ranges.json");

        long existingBytes = remote.SupportsRanges && HasReliableValidator(remote) && File.Exists(temporaryPath)
            ? new FileInfo(temporaryPath).Length
            : 0;

        if (!remote.SupportsRanges || existingBytes < 0 || remote.TotalBytes is > 0 && existingBytes >= remote.TotalBytes.Value)
        {
            if (existingBytes > 0 || File.Exists(temporaryPath))
                TryDeleteFile(temporaryPath);
            existingBytes = 0;
        }

        SetLegacyFileInitialBytes(fileIndex, existingBytes);
        ReportLegacyAggregateProgress(fileName, fileIndex, fileCount, existingBytes, remote.TotalBytes, CalculatePercent(existingBytes, remote.TotalBytes), progress, true);

        HttpResponseMessage response;
        using (var request = new HttpRequestMessage(HttpMethod.Get, url))
        {
            if (existingBytes > 0)
            {
                request.Headers.Range = new RangeHeaderValue(existingBytes, null);
                ApplyIfRangeValidator(request, remote);
            }

            response = await _http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct);
        }

        ContentRangeHeaderValue? resumeRange = response.Content.Headers.ContentRange;
        bool resumeAccepted = existingBytes > 0 &&
            response.StatusCode == HttpStatusCode.PartialContent &&
            resumeRange?.From == existingBytes &&
            resumeRange.To.HasValue &&
            resumeRange.Length is > 0 &&
            resumeRange.To.Value == resumeRange.Length.Value - 1 &&
            (remote.TotalBytes is null || resumeRange.Length == remote.TotalBytes);

        bool mustRestartFromBeginning = response.StatusCode == HttpStatusCode.RequestedRangeNotSatisfiable ||
            response.StatusCode == HttpStatusCode.PartialContent && !resumeAccepted;
        if (mustRestartFromBeginning)
        {
            response.Dispose();
            using var restartRequest = new HttpRequestMessage(HttpMethod.Get, url);
            response = await _http.SendAsync(restartRequest, HttpCompletionOption.ResponseHeadersRead, ct);
        }

        using (response)
        {
            if (!response.IsSuccessStatusCode && response.StatusCode != HttpStatusCode.PartialContent)
                throw CreateHttpDownloadException(url, response.StatusCode);

            if (!resumeAccepted && existingBytes > 0)
            {
                existingBytes = 0;
                SetLegacyFileInitialBytes(fileIndex, 0);
            }

            long? totalBytes = response.Content.Headers.ContentRange?.Length ?? remote.TotalBytes;
            if (!resumeAccepted && response.StatusCode == HttpStatusCode.OK &&
                response.Content.Headers.ContentLength is long fullContentLength)
            {
                totalBytes = fullContentLength;
            }
            else if (totalBytes is null && response.Content.Headers.ContentLength is long contentLength)
            {
                totalBytes = resumeAccepted ? existingBytes + contentLength : contentLength;
            }

            if (totalBytes is > 0)
                RegisterLegacyFileTotal(fileIndex, totalBytes.Value);

            await using Stream input = await response.Content.ReadAsStreamAsync(ct);
            await using var output = new FileStream(temporaryPath, resumeAccepted ? FileMode.Append : FileMode.Create,
                FileAccess.Write, FileShare.None, BufferSize, FileOptions.Asynchronous | FileOptions.SequentialScan);

            var rateLimiter = new DownloadRateLimiter(Math.Max(0, speedLimitKbps) * 1024L);
            byte[] buffer = new byte[BufferSize];
            long downloaded = existingBytes;

            while (true)
            {
                ct.ThrowIfCancellationRequested();
                await WaitIfPausedAsync(ct);

                int read = await input.ReadAsync(buffer.AsMemory(0, buffer.Length), ct);
                if (read == 0)
                    break;

                await rateLimiter.WaitAsync(read, ct);
                await output.WriteAsync(buffer.AsMemory(0, read), ct);
                downloaded += read;
                addTransferredBytes(read);

                ReportLegacyRangeProgress(fileName, fileIndex, fileCount, downloaded, totalBytes, getTransferredBytes(), progress, false);
            }

            await output.FlushAsync(ct);
            ct.ThrowIfCancellationRequested();

            if (totalBytes is > 0 && downloaded != totalBytes.Value)
            {
                throw new DownloadException(DownloadErrorType.ProcessError,
                    $"The downloaded file size is invalid. Expected {totalBytes.Value:N0} bytes, got {downloaded:N0} bytes.", url, fileName: fileName);
            }

            File.Move(temporaryPath, finalPath, true);
            long transferred = getTransferredBytes();
            ReportLegacyAggregateProgress(fileName, fileIndex, fileCount, downloaded, totalBytes ?? downloaded, 100, progress, true, transferred);
            CommitLegacyFile(fileIndex, downloaded, totalBytes ?? downloaded, transferred);
            Logger.Info($"Legacy single-stream download completed: {fileName}; Bytes={downloaded:N0}; RangeResume={resumeAccepted}");
        }
    }

    private void ReportLegacyRangeProgress(
        string fileName,
        int fileIndex,
        int fileCount,
        long availableBytes,
        long? totalBytes,
        long transferredBytes,
        IProgress<DownloadProgressInfo> progress,
        bool force)
    {
        long now = Environment.TickCount64;
        long previous = Interlocked.Read(ref _lastRangeProgressTick);
        if (!force && now - previous < 250)
            return;

        if (Interlocked.CompareExchange(ref _lastRangeProgressTick, now, previous) != previous && !force)
            return;

        ReportLegacyAggregateProgress(fileName, fileIndex, fileCount, availableBytes, totalBytes, CalculatePercent(availableBytes, totalBytes), progress, force, transferredBytes);
    }

    private static void ApplyIfRangeValidator(HttpRequestMessage request, RemoteResourceInfo remote)
    {
        if (!string.IsNullOrWhiteSpace(remote.ETag) &&
            EntityTagHeaderValue.TryParse(remote.ETag, out EntityTagHeaderValue? entityTag) &&
            entityTag is not null && !entityTag.IsWeak)
        {
            request.Headers.IfRange = new RangeConditionHeaderValue(entityTag);
        }
        else if (remote.LastModified.HasValue)
        {
            request.Headers.IfRange = new RangeConditionHeaderValue(remote.LastModified.Value);
        }
    }

    private static bool HasReliableValidator(RemoteResourceInfo remote)
    {
        if (remote.LastModified.HasValue)
            return true;

        return !string.IsNullOrWhiteSpace(remote.ETag) &&
            EntityTagHeaderValue.TryParse(remote.ETag, out EntityTagHeaderValue? entityTag) &&
            entityTag is not null && !entityTag.IsWeak;
    }

    private static RangeDownloadState? LoadRangeDownloadState(string statePath)
    {
        if (!File.Exists(statePath))
            return null;

        try
        {
            string json = File.ReadAllText(statePath);
            return JsonSerializer.Deserialize<RangeDownloadState>(json, RangeStateJsonOptions);
        }
        catch (Exception ex)
        {
            Logger.Warn(ex, $"Unable to read range download state: {statePath}");
            return null;
        }
    }

    private static void SaveRangeDownloadState(string statePath, RangeDownloadState state)
    {
        string temporaryStatePath = statePath + ".tmp";
        string json = JsonSerializer.Serialize(state, RangeStateJsonOptions);
        File.WriteAllText(temporaryStatePath, json);
        File.Move(temporaryStatePath, statePath, true);
    }

    private void ResetAggregateLegacyMetrics()
    {
        lock (_aggregateLock)
        {
            _legacyFileInitialBytes.Clear();
            _legacyFileTotalBytes.Clear();
            _legacyCompletedAvailableBytes = 0;
            _legacyCompletedTransferredBytes = 0;
            _legacyKnownTotalBytes = 0;
            _legacyAllTotalsKnown = false;
            _legacyExpectedFileCount = 0;
            _transferMetrics.Reset(0);
            _lastRangeProgressTick = 0;
        }
    }

    private void RegisterLegacyFileTotal(int fileIndex, long totalBytes)
    {
        if (totalBytes <= 0)
            return;

        lock (_aggregateLock)
        {
            long oldTotal = _legacyFileTotalBytes.GetValueOrDefault(fileIndex);
            if (oldTotal == totalBytes)
                return;

            if (oldTotal > 0)
                _legacyKnownTotalBytes = Math.Max(0, _legacyKnownTotalBytes - oldTotal);

            _legacyKnownTotalBytes = SaturatingAdd(_legacyKnownTotalBytes, totalBytes);
            _legacyFileTotalBytes[fileIndex] = totalBytes;
            if (_legacyExpectedFileCount > 0 &&
                _legacyFileTotalBytes.Count == _legacyExpectedFileCount &&
                _legacyFileTotalBytes.Values.All(total => total > 0))
            {
                _legacyAllTotalsKnown = true;
            }
            _transferMetrics.SetTotalBytes(_legacyAllTotalsKnown ? _legacyKnownTotalBytes : 0);
        }
    }

    private void BeginLegacyFile(int fileIndex, long initialBytes, long totalBytes)
    {
        lock (_aggregateLock)
        {
            _legacyFileInitialBytes[fileIndex] = Math.Max(0, initialBytes);
            if (totalBytes > 0)
                RegisterLegacyFileTotal(fileIndex, totalBytes);
        }
    }

    private void SetLegacyFileInitialBytes(int fileIndex, long initialBytes)
    {
        lock (_aggregateLock)
            _legacyFileInitialBytes[fileIndex] = Math.Max(0, initialBytes);
    }

    private void CommitLegacyFile(
        int fileIndex,
        long availableBytes,
        long totalBytes,
        long? networkTransferredBytes = null)
    {
        lock (_aggregateLock)
        {
            long available = Math.Max(0, availableBytes);
            long initial = _legacyFileInitialBytes.GetValueOrDefault(fileIndex);
            long networkTransferred = Math.Max(0, networkTransferredBytes ?? (available - initial));

            _legacyCompletedAvailableBytes = SaturatingAdd(_legacyCompletedAvailableBytes, available);
            _legacyCompletedTransferredBytes = SaturatingAdd(_legacyCompletedTransferredBytes, networkTransferred);

            if (totalBytes > 0)
                RegisterLegacyFileTotal(fileIndex, totalBytes);

            _legacyFileInitialBytes.Remove(fileIndex);
        }
    }

    private void ReportLegacyAggregateProgress(
        string fileName,
        int fileIndex,
        int fileCount,
        long currentFileAvailableBytes,
        long? currentFileTotalBytes,
        double? currentFilePercent,
        IProgress<DownloadProgressInfo> progress,
        bool force,
        long? currentTransferredBytes = null)
    {
        UnifiedTransferMetricsSnapshot metrics;
        long aggregateTotal;
        long currentInitialBytes;

        lock (_aggregateLock)
        {
            if (currentFileTotalBytes is > 0)
                RegisterLegacyFileTotal(fileIndex, currentFileTotalBytes.Value);

            currentInitialBytes = _legacyFileInitialBytes.GetValueOrDefault(fileIndex);
            long currentAvailable = Math.Max(0, currentFileAvailableBytes);
            long currentTransferred = Math.Max(0, currentTransferredBytes ?? (currentAvailable - currentInitialBytes));
            long aggregateAvailable = SaturatingAdd(_legacyCompletedAvailableBytes, currentAvailable);
            long aggregateTransferred = SaturatingAdd(_legacyCompletedTransferredBytes, currentTransferred);
            aggregateTotal = _legacyAllTotalsKnown && _legacyKnownTotalBytes > 0 ? _legacyKnownTotalBytes : 0;

            _transferMetrics.SetTotalBytes(aggregateTotal);
            metrics = _transferMetrics.Update(aggregateAvailable, aggregateTransferred, force);
        }

        bool aggregateTotalKnown = aggregateTotal > 0;
        bool currentFileTotalKnown = currentFileTotalBytes is > 0;
        long displayedBytes = aggregateTotalKnown
            ? metrics.AvailableBytes
            : currentFileTotalKnown
                ? Math.Max(0, currentFileAvailableBytes)
                : metrics.AvailableBytes;
        long? displayedTotal = aggregateTotalKnown
            ? aggregateTotal
            : currentFileTotalKnown
                ? currentFileTotalBytes
                : null;
        double? displayedPercent = aggregateTotalKnown
            ? Math.Clamp(metrics.AvailableBytes * 100d / aggregateTotal, 0, 100)
            : currentFileTotalKnown
                ? currentFilePercent ?? CalculatePercent(currentFileAvailableBytes, currentFileTotalBytes)
                : null;

        long effectiveSpeed = (long)Math.Clamp(metrics.SpeedBytesPerSecond, 0, long.MaxValue);
        TimeSpan? effectiveEta = metrics.Eta;
        if (!aggregateTotalKnown && currentFileTotalKnown)
        {
            long remainingBytes = Math.Max(0, currentFileTotalBytes.GetValueOrDefault() - currentFileAvailableBytes);
            effectiveEta = CalculateEtaFromSpeed(remainingBytes, metrics.SpeedBytesPerSecond);
        }

        progress.Report(new DownloadProgressInfo
        {
            BytesReceived = displayedBytes,
            TotalBytes = displayedTotal,
            Percent = displayedPercent,
            SpeedBytesPerSecond = effectiveSpeed,
            Eta = effectiveEta,
            FileName = fileName,
            FileIndex = fileIndex,
            FileCount = fileCount
        });
    }

    private static DownloadException CreateHttpDownloadException(string url, HttpStatusCode statusCode)
    {
        int status = (int)statusCode;
        return status switch
        {
            401 => new DownloadException(DownloadErrorType.Unauthorized, $"The download server requires authorization (HTTP {status}).", url, httpStatusCode: status),
            403 => new DownloadException(DownloadErrorType.Forbidden, $"Access to the requested file was denied (HTTP {status}).", url, httpStatusCode: status),
            404 => new DownloadException(DownloadErrorType.NotFound, $"The requested file was not found (HTTP {status}).", url, httpStatusCode: status),
            408 => new DownloadException(DownloadErrorType.Timeout, $"The download server timed out the request (HTTP {status}).", url, httpStatusCode: status),
            429 => new DownloadException(DownloadErrorType.RateLimited, $"The download server is rate limiting requests (HTTP {status}).", url, httpStatusCode: status),
            >= 500 and <= 599 => new DownloadException(DownloadErrorType.ServerError, $"The download server returned an error (HTTP {status}).", url, httpStatusCode: status),
            _ => new DownloadException(DownloadErrorType.Unknown, $"The download server returned HTTP {status}.", url, httpStatusCode: status)
        };
    }

    private static TimeSpan? CalculateEtaFromSpeed(long remainingBytes, double speedBytesPerSecond)
    {
        if (remainingBytes <= 0)
            return TimeSpan.Zero;

        if (!double.IsFinite(speedBytesPerSecond) || speedBytesPerSecond <= 0)
            return null;

        double etaSeconds = remainingBytes / speedBytesPerSecond;
        if (!double.IsFinite(etaSeconds) || etaSeconds < 0)
            return null;

        if (etaSeconds >= TimeSpan.MaxValue.TotalSeconds)
            return TimeSpan.MaxValue;

        return TimeSpan.FromSeconds(etaSeconds);
    }

    private static double? CalculatePercent(long bytesReceived, long? totalBytes)
    {
        if (totalBytes is not > 0)
            return null;

        return Math.Clamp(bytesReceived * 100d / totalBytes.Value, 0, 100);
    }

    private static long SaturatingAdd(long left, long right)
    {
        if (right <= 0)
            return Math.Max(0, left);

        if (left > long.MaxValue - right)
            return long.MaxValue;

        return left + right;
    }

    private async Task WaitIfPausedAsync(CancellationToken ct)
    {
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            Task waitTask;

            lock (_stateLock)
            {
                if (!_isPaused)
                    return;
                waitTask = _resumeSource.Task;
            }

            await waitTask.WaitAsync(ct);
        }
    }

    private static string GetFileName(string url)
    {
        if (!Uri.TryCreate(url, UriKind.Absolute, out Uri? uri))
            throw new DownloadException(DownloadErrorType.InvalidUrl, "The download URL is invalid.", url);

        string fileName = Path.GetFileName(uri.LocalPath);
        if (string.IsNullOrWhiteSpace(fileName))
            throw new DownloadException(DownloadErrorType.InvalidUrl, "Could not determine the file name from the download URL.", url);

        return fileName;
    }

    private static TaskCompletionSource<bool> CreateCompletedSource()
    {
        var source = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        source.TrySetResult(true);
        return source;
    }

    private static void TryDeleteFile(string path)
    {
        if (!File.Exists(path))
            return;

        try { File.Delete(path); }
        catch (Exception ex) { Logger.Warn(ex, $"Unable to delete temporary download file: {path}"); }
    }

    private void ThrowIfDisposed()
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(DownloadService));
    }

    public void Dispose()
    {
        if (_disposed)
            return;

        _disposed = true;
        Logger.Info("Legacy DownloadService disposing.");

        try { _activeCancellationSource?.Cancel(); }
        catch {}

        try { _http.Dispose(); }
        catch (Exception ex)
        {
            Logger.Warn(ex, "Failed to dispose Legacy HTTP client.");
        }

        lock (_stateLock)
        {
            _isPaused = false;
            _resumeSource.TrySetResult(true);
        }

        Logger.Info("Legacy DownloadService disposed.");
    }

    private sealed class RangeNotSupportedException(string message) : Exception(message)
    {
    }

    private sealed class RemoteResourceInfo
    {
        public long? TotalBytes { get; init; }
        public bool SupportsRanges { get; init; }
        public string? ETag { get; init; }
        public DateTimeOffset? LastModified { get; init; }
    }

    private sealed class RangeDownloadState
    {
        public string Url { get; set; } = string.Empty;
        public long TotalBytes { get; set; }
        public long SegmentSize { get; set; }
        public int SegmentCount { get; set; }
        public string? ETag { get; set; }
        public DateTimeOffset? LastModified { get; set; }
        public List<int> CompletedSegments { get; set; } = [];
    }

    private sealed class DownloadRateLimiter(long limitBytesPerSecond)
    {
        private readonly long _limitBytesPerSecond = Math.Max(0, limitBytesPerSecond);
        private readonly long _startTimestamp = Stopwatch.GetTimestamp();
        private long _scheduledBytes;

        public async ValueTask WaitAsync(int bytes, CancellationToken ct)
        {
            if (_limitBytesPerSecond <= 0 || bytes <= 0)
                return;

            long totalBytes = Interlocked.Add(ref _scheduledBytes, bytes);
            double targetSeconds = totalBytes / (double)_limitBytesPerSecond;

            while (true)
            {
                ct.ThrowIfCancellationRequested();
                double elapsedSeconds = Stopwatch.GetElapsedTime(_startTimestamp).TotalSeconds;
                double delaySeconds = targetSeconds - elapsedSeconds;
                if (delaySeconds <= 0)
                    return;

                await Task.Delay(TimeSpan.FromSeconds(Math.Min(delaySeconds, 1)), ct);
            }
        }
    }
}
