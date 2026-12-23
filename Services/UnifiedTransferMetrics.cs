namespace KitsuneSophonDownloader.Services;

public readonly record struct UnifiedTransferMetricsSnapshot(
    double SpeedBytesPerSecond, TimeSpan? Eta,
    long AvailableBytes,
    long RemainingBytes);

public sealed class UnifiedTransferMetrics
{
    private const double SpeedSmoothingFactor = 0.20;
    private const long PublishIntervalMilliseconds = 250;
    private const long SpeedWindowMilliseconds = 5000;
    private const long ResetAfterIdleMilliseconds = 5000;

    private readonly object _lock = new();
    private readonly Queue<(long Time, long Bytes)> _samples = new();

    private long _totalBytes;
    private long _lastPublishTime;
    private double _smoothedSpeed;
    private long _lastTransferredBytes;
    private long _lastMovementTime;

    public void Reset(long totalBytes)
    {
        lock (_lock)
        {
            _samples.Clear();
            _totalBytes = Math.Max(0, totalBytes);
            _lastPublishTime = Environment.TickCount64;
            _smoothedSpeed = 0;
            _lastTransferredBytes = 0;
            _lastMovementTime = _lastPublishTime;
        }
    }

    public void SetTotalBytes(long totalBytes)
    {
        lock (_lock)
            _totalBytes = Math.Max(0, totalBytes);
    }

    public UnifiedTransferMetricsSnapshot Update(
        long availableBytes,
        long transferredBytes,
        bool force = false)
    {
        long now = Environment.TickCount64;

        lock (_lock)
        {
            availableBytes = Math.Clamp(availableBytes, 0, _totalBytes > 0 ? _totalBytes : long.MaxValue);
            transferredBytes = Math.Max(0, transferredBytes);

            bool shouldSample = force || now - _lastPublishTime >= PublishIntervalMilliseconds;
            if (shouldSample)
            {
                _samples.Enqueue((now, transferredBytes));

                while (_samples.Count > 1 && now - _samples.Peek().Time > SpeedWindowMilliseconds)
                    _samples.Dequeue();

                if (transferredBytes > _lastTransferredBytes)
                    _lastMovementTime = now;

                _lastTransferredBytes = transferredBytes;
                _lastPublishTime = now;

                if (_samples.Count >= 2)
                {
                    var oldest = _samples.Peek();
                    long elapsed = now - oldest.Time;
                    long delta = transferredBytes - oldest.Bytes;

                    if (elapsed >= PublishIntervalMilliseconds && delta > 0)
                    {
                        double measuredSpeed = delta * 1000d / elapsed;

                        if (IsFinitePositive(measuredSpeed))
                        {
                            _smoothedSpeed = _smoothedSpeed <= 0
                                ? measuredSpeed
                                : _smoothedSpeed * (1d - SpeedSmoothingFactor) + measuredSpeed * SpeedSmoothingFactor;
                        }
                    }
                }
            }

            if (now - _lastMovementTime >= ResetAfterIdleMilliseconds)
                _smoothedSpeed = 0;

            bool hasKnownTotal = _totalBytes > 0;
            long remainingBytes = hasKnownTotal
                ? Math.Max(0, _totalBytes - availableBytes)
                : 0;
            TimeSpan? eta = hasKnownTotal ? CalculateEta(remainingBytes) : null;

            return new UnifiedTransferMetricsSnapshot(
                Math.Max(0, _smoothedSpeed),
                eta,
                availableBytes,
                remainingBytes);
        }
    }

    private TimeSpan? CalculateEta(long remainingBytes)
    {
        if (remainingBytes <= 0)
            return TimeSpan.Zero;

        if (!IsFinitePositive(_smoothedSpeed))
            return null;

        double etaSeconds = remainingBytes / _smoothedSpeed;
        if (!IsFinitePositive(etaSeconds))
            return null;

        if (etaSeconds >= TimeSpan.MaxValue.TotalSeconds)
            return TimeSpan.MaxValue;

        return TimeSpan.FromSeconds(etaSeconds);
    }

    private static bool IsFinitePositive(double value) =>
        value > 0 && !double.IsNaN(value) && !double.IsInfinity(value);
}
