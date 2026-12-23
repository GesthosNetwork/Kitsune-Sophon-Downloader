namespace KitsuneSophonDownloader.Services;

internal static class NetworkClient
{
    private static readonly NLog.Logger Logger = NLog.LogManager.GetCurrentClassLogger();
    public static SocketsHttpHandler CreateHandler(AppSettings settings)
    {
        int maxConnections = Math.Clamp(settings.MaxHttpHandle, 1, 256);
        Logger.Debug($"Creating HTTP handler. MaxConnectionsPerServer={maxConnections}, ProxyMode={settings.ProxyMode}.");

        var handler = new SocketsHttpHandler
        {
            MaxConnectionsPerServer = maxConnections,
            UseProxy = !string.Equals(settings.ProxyMode, "Direct", StringComparison.OrdinalIgnoreCase)
        };

        if (string.Equals(settings.ProxyMode, "Custom", StringComparison.OrdinalIgnoreCase) &&
            !string.IsNullOrWhiteSpace(settings.ProxyHost))
        {
            handler.Proxy = new WebProxy(new Uri(BuildProxyUri(settings.ProxyHost, settings.ProxyPort)));
        }

        return handler;
    }

    private static string BuildProxyUri(string host, int port)
    {
        string normalizedHost = host.Trim();
        if (normalizedHost.StartsWith("http://", StringComparison.OrdinalIgnoreCase))
            normalizedHost = normalizedHost[7..];
        else if (normalizedHost.StartsWith("https://", StringComparison.OrdinalIgnoreCase))
            normalizedHost = normalizedHost[8..];

        normalizedHost = normalizedHost.TrimEnd('/');
        return $"http://{normalizedHost}:{Math.Clamp(port, 1, 65535)}";
    }
}
