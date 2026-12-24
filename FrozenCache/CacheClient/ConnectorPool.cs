using System.Collections.Concurrent;
using System.Diagnostics;
using System.Threading.Channels;
using Messages;

namespace CacheClient;

/// <summary>
///     Manage a pool of connectors to the cache server. If the pool is empty the client awaits for a connector to become
///     available.
///     One pool is created for each cache server.
/// </summary>
public sealed class ConnectorPool : IDisposable, IAsyncDisposable
{
    /// <summary>
    ///     The idle connectors. Replaced by a new, empty one when the connection is lost: the old one is completed,
    ///     so that callers waiting in <see cref="Get" /> fail at once instead of waiting until the watchdog
    ///     reconnects.
    /// </summary>
    private volatile Channel<Connector> _pool = Channel.CreateUnbounded<Connector>();

    
    public string Address { get; }

    private volatile bool _isConnected;

    public bool IsConnected
    {
        get => _isConnected;
        private set => _isConnected = value;
    }

    /// <summary>
    /// Raised by the watchdog when a collection's last version differs from the one observed on the previous
    /// check against this server.
    /// </summary>
    public event EventHandler<NewVersionEventArgs>? NewVersion;

    /// <summary>
    /// Last version seen for each collection, by collection name. Written only by the watchdog task (which
    /// runs one iteration at a time), but read by arbitrary caller threads wanting to route a query to a
    /// server known to have a specific collection's latest version - hence the concurrent dictionary.
    /// </summary>
    private readonly ConcurrentDictionary<string, string> _lastKnownVersions = new();

    /// <summary>
    /// Last known version of every collection this server has reported, by collection name.
    /// </summary>
    public IReadOnlyDictionary<string, string> LastKnownVersions => _lastKnownVersions;

    private readonly string _server;
    private readonly int _port;
    private readonly int _capacity;
    private readonly bool _useSsl;
    private readonly bool _validateServerCertificate;

    /// <summary>
    ///     Watchdog task to monitor the connection status and reconnect if necessary.
    /// </summary>
    private readonly Task _watchDogTask;

    private readonly CancellationTokenSource _cancellationTokenSource = new();

    /// <summary>
    ///     Multiplexed connections opened on demand by <see cref="GetMultiplexed" /> (null slots: not opened yet, or
    ///     closed), used in turn. Replaced by an empty array when the connection is lost.
    /// </summary>
    private volatile MultiplexedConnector?[] _multiplexed = [];

    private readonly object _multiplexedLock = new();

    private int _nextMultiplexed;

    /// <summary>The server closed the connection on a multiplexing request: an older server.</summary>
    private volatile bool _multiplexingNotSupported;

    /// <summary>
    ///     After a failed open (server reachable, connection refused or TLS failure...), no new attempt before this
    ///     time (<see cref="Environment.TickCount64" />): queries use classic connectors meanwhile instead of each
    ///     trying to connect.
    /// </summary>
    private long _multiplexedRetryAfter;

    /// <summary>
    ///     Number of multiplexed connections to this server (default 4), each carrying any number of concurrent point
    ///     queries: see <see cref="GetMultiplexed" />. 0 turns multiplexing off. Set it before the first query.
    /// </summary>
    public int MultiplexedConnections { get; set; } = 4;

    /// <summary>
    ///     Callers of the multiplexed connections resume on their read loop instead of the thread pool (default
    ///     false): about 10 µs less per query for a lone caller, but a caller must then never block between awaits.
    ///     See <see cref="MultiplexedConnector" />. Set it before the first query.
    /// </summary>
    public bool InlineCompletions { get; set; }

    private int _inFlight;

    /// <summary>
    ///     Queries by key the <see cref="Aggregator" /> has in flight on this server: it sends the next one to the
    ///     server with the fewest, the last one chosen on a tie.
    /// </summary>
    public int InFlight => Volatile.Read(ref _inFlight);

    private long _requests;

    /// <summary>Queries by key the <see cref="Aggregator" /> sent to this server so far.</summary>
    public long Requests => Interlocked.Read(ref _requests);

    internal void BeginRequest()
    {
        Interlocked.Increment(ref _inFlight);
        Interlocked.Increment(ref _requests);
    }

    internal void EndRequest() => Interlocked.Decrement(ref _inFlight);

    /// <summary>
    ///     Closes the idle connectors and completes their channel, which fails the callers waiting for one. With
    ///     <paramref name="reopen" />, a new empty channel takes its place, for the connectors of the next
    ///     reconnection; otherwise (on dispose) the pool stays closed.
    /// </summary>
    private void ClosePool(bool reopen)
    {
        CloseMultiplexed();

        var closed = reopen ? Interlocked.Exchange(ref _pool, Channel.CreateUnbounded<Connector>()) : _pool;

        closed.Writer.TryComplete();

        while (closed.Reader.TryRead(out var connector))
        {
            connector.Dispose();
        }
    }
    

    /// <summary>
    ///     Manage a pool of connectors to the cache server. If the pool is empty the client awaits for a connector to become
    ///     available.
    ///     One pool is created for each cache server.
    /// </summary>
    public ConnectorPool(int capacity, string server, int port, int watchDogFrequencyInMilliseconds = 10_000,
        bool useSsl = false, bool validateServerCertificate = true)
    {
        if (capacity < 1) throw new ArgumentOutOfRangeException(nameof(capacity), "Capacity must be at least 1");

        ArgumentException.ThrowIfNullOrWhiteSpace(server);

        if (port is <= 0 or > 65535)
            throw new ArgumentOutOfRangeException(nameof(port), "Port must be between 1 and 65535");

        Address = $"{server}:{port}";

        _server = server;
        _port = port;

        _capacity = capacity;
        _useSsl = useSsl;
        _validateServerCertificate = validateServerCertificate;

        InternalConnect();

        var tk = _cancellationTokenSource.Token;

        // Start the watchdog task to monitor the connection status and reconnect if necessary. Not Task.Run's
        // token: cancelled before the task started, it would end the task as cancelled, and Dispose, waiting for
        // it, would throw. RunWatchDog stops on its own when the token is cancelled and never throws.
        _watchDogTask = Task.Run(() => RunWatchDog(watchDogFrequencyInMilliseconds, tk), CancellationToken.None);
    }

    /// <summary>
    /// Periodically checks server health and reconnects if necessary, until <paramref name="token"/> is
    /// cancelled. Runs for the lifetime of the pool as the body of <see cref="_watchDogTask"/>.
    /// </summary>
    private async Task RunWatchDog(int frequencyInMilliseconds, CancellationToken token)
    {
        try
        {
            while (true)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(frequencyInMilliseconds), token);

                Debug.Print($"watchdog begin;frequency = {frequencyInMilliseconds} ");

                token.ThrowIfCancellationRequested();

                await WatchDogTick();

                Debug.Print("watchdog end");
            }
        }
        catch (OperationCanceledException)
        {
            Debug.Print("watchdog operation canceled exception");
            // ignore
        }
        catch (Exception)
        {
            Debug.Print("watchdog exception");
        }
    }

    /// <summary>
    /// One watchdog check: verifies the server is reachable (via a pooled connector if the pool believes
    /// it's connected, via a throwaway one otherwise), marks the pool disconnected and clears it if not, and
    /// tries to reconnect if the server turned out to be up but the pool was still empty.
    /// </summary>
    private async Task WatchDogTick()
    {
        var serverUp = IsConnected
            ? await CheckServerUpUsingPooledConnector()
            : await CheckServerUpUsingNewConnector();

        if (!serverUp)
        {
            MarkAsNotConnected();

            Debug.Print("watchdog : server is down, clearing pool and marking as not connected");
        }

        // If the server is up and the pool is empty, we can try to reconnect
        if (serverUp && !IsConnected)
        {
            Debug.Print("watchdog : reconnect");

            try
            {
                InternalConnect();
            }
            catch (Exception)
            {
                Debug.Print("watchdog : reconnect failed, pool is still empty");
            }
        }
    }

    /// <summary>
    /// Checks server health by borrowing an existing connector from the pool - used when the pool believes
    /// it's still connected. The connector is always returned to the pool, whether or not the check
    /// succeeded, so a failed check doesn't silently drain the pool by one connector each time.
    /// </summary>
    private async Task<bool> CheckServerUpUsingPooledConnector()
    {
        Debug.Print("watchdog : is connected check with pooled connector");

        Connector? testConnector = null;
        try
        {
            testConnector = await Get();
            await CheckCollectionVersions(testConnector);
            Debug.Print("watchdog : still connected");
            return true;
        }
        catch (Exception)
        {
            Debug.Print("watchdog : exception while checking connection");
            return false;
        }
        finally
        {
            if (testConnector != null)
                Return(testConnector);
        }
    }

    /// <summary>
    /// Checks server health with a fresh, throwaway connector - used when the pool believes it's
    /// disconnected, since there's nothing pooled to borrow.
    /// </summary>
    private async Task<bool> CheckServerUpUsingNewConnector()
    {
        Debug.Print("watchdog : not connected check with new connector");

        try
        {
            using var connector = new Connector(_server, _port, _useSsl, _validateServerCertificate);

            if (!connector.Connect())
            {
                Debug.Print("watchdog : connect returned false");
                return false;
            }

            Debug.Print("watchdog : connected, checking collection versions");

            var serverUp = false;
            try
            {
                await CheckCollectionVersions(connector);
                serverUp = true;
            }
            catch (Exception)
            {
                Debug.Print("watchdog : exception while checking collection versions on reconnect");
            }

            Debug.Print($"watchdog : server is up again:{serverUp}");

            return serverUp;
        }
        catch (Exception e)
        {
            Debug.Print($"watchdog : exception while connecting:{e.Message}");
            // ignore connection errors, we will try to reconnect later
            return false;
        }
    }

    /// <summary>
    /// Fetches the current collections description from the server and raises <see cref="NewVersion"/> for
    /// every collection whose last version differs from the one observed on the previous check.
    /// </summary>
    /// <param name="connector"></param>
    /// <param name="raiseEvents">
    /// When false, versions are recorded but no event is raised even for a collection observed for the first
    /// time. Used for the one-off baseline established right after connecting, so that a freshly (re)connected
    /// pool doesn't fire an event for every pre-existing collection it just discovered. Regular watchdog ticks
    /// always raise events (the default), including for a collection seen for the first time on this pool -
    /// once the baseline exists, a genuinely new name showing up is real news.
    /// </param>
    private async Task CheckCollectionVersions(Connector connector, bool raiseEvents = true)
    {
        var description = await connector.GetCollectionsDescription();

        foreach (var collection in description.Collections)
        {
            if (_lastKnownVersions.TryGetValue(collection.Name, out var previousVersion) &&
                previousVersion == collection.LastVersion)
                continue;

            _lastKnownVersions[collection.Name] = collection.LastVersion;

            if (raiseEvents)
                NewVersion?.Invoke(this, new NewVersionEventArgs(collection.Name, collection.LastVersion));
        }
    }

    private void InternalConnect()
    {
        // the server may have been upgraded meanwhile
        _multiplexingNotSupported = false;
        _multiplexedRetryAfter = 0;

        for (var i = 0; i < _capacity; i++)
        {
            var connector = new Connector(_server, _port, _useSsl, _validateServerCertificate);
            if (!connector.Connect() || !_pool.Writer.TryWrite(connector))
                connector.Dispose();
        }

        IsConnected = _pool.Reader.TryPeek(out _);

        if (!IsConnected)
            return;

        // establish the collection-version baseline immediately, so a caller has usable data as soon as
        // this pool reports connected, instead of waiting for the first watchdog tick
        try
        {
            var connector = Get().GetAwaiter().GetResult();
            try
            {
                CheckCollectionVersions(connector, raiseEvents: false).GetAwaiter().GetResult();
            }
            finally
            {
                Return(connector);
            }
        }
        catch (Exception)
        {
            Debug.Print("InternalConnect : exception while establishing the initial version baseline");
        }
    }


    /// <summary>
    ///     Gets a connector from the pool, waiting if necessary until one becomes available. Throws
    ///     <see cref="InvalidOperationException" /> if the pool is not connected, including when it loses its
    ///     connection while waiting.
    /// </summary>
    /// <returns>A connector from the pool.</returns>
    public async Task<Connector> Get()
    {
        // the channel first: if the pool is marked as not connected after this, the channel is completed, and
        // if before, the check below sees it
        var pool = _pool;

        if (!IsConnected)
            throw NotConnected();

        try
        {
            // no cancellation: a waiting caller is released when the pool loses its connection or is disposed,
            // both of which complete the channel
            return await pool.Reader.ReadAsync(CancellationToken.None);
        }
        catch (ChannelClosedException)
        {
            throw NotConnected();
        }
    }

    /// <summary>
    ///     A multiplexed connection to this server, shared by every caller (point queries only), or null when
    ///     multiplexing is off, not supported by the server, or can't be opened now: the caller then uses a classic
    ///     connector from <see cref="Get" />. Connections are opened on first use and used in turn. After a connection
    ///     failure on one, call <see cref="MarkAsNotConnected" />, as with a classic connector.
    /// </summary>
    public MultiplexedConnector? GetMultiplexed()
    {
        var count = MultiplexedConnections;
        if (count <= 0 || _multiplexingNotSupported || !IsConnected || _disposed)
            return null;

        var slots = _multiplexed;
        if (slots.Length == count)
        {
            var connector = slots[(int)((uint)Interlocked.Increment(ref _nextMultiplexed) % (uint)count)];
            if (connector is { IsHealthy: true })
                return connector;
        }

        return OpenMultiplexed(count);
    }

    private MultiplexedConnector? OpenMultiplexed(int count)
    {
        lock (_multiplexedLock)
        {
            if (_multiplexingNotSupported || !IsConnected || _disposed)
                return null;

            var slots = _multiplexed;
            if (slots.Length != count)
            {
                slots = new MultiplexedConnector?[count];
                _multiplexed = slots;
            }

            var index = (int)((uint)_nextMultiplexed % (uint)count);
            var connector = slots[index];
            if (connector is { IsHealthy: true })
                return connector;

            if (Environment.TickCount64 < _multiplexedRetryAfter)
                return null;

            connector?.Dispose();
            slots[index] = null;

            var opened = new MultiplexedConnector(_server, _port, _useSsl, _validateServerCertificate,
                InlineCompletions);
            if (opened.Connect())
            {
                slots[index] = opened;
                return opened;
            }

            if (opened.NotSupported)
                _multiplexingNotSupported = true;
            else
                _multiplexedRetryAfter = Environment.TickCount64 + 1000;

            opened.Dispose();
            return null;
        }
    }

    private void CloseMultiplexed()
    {
        MultiplexedConnector?[] closed;
        lock (_multiplexedLock)
        {
            closed = _multiplexed;
            _multiplexed = [];
        }

        foreach (var connector in closed)
            connector?.Dispose();
    }

    private static InvalidOperationException NotConnected() =>
        new("The pool is not connected to the server. Please check the connection status.");

    /// <summary>
    ///     Returns a connector back to the pool.
    /// </summary>
    /// <param name="connector">The connector to return.</param>
    public void Return(Connector connector)
    {
        ArgumentNullException.ThrowIfNull(connector);

        if (!connector.IsHealthy)
        {
            connector.Dispose();
            MarkAsNotConnected();
            return;
        }

        // not into a pool that lost its connection (or was disposed) meanwhile: it is refilled on reconnection
        var pool = _pool;
        if (!IsConnected || !pool.Writer.TryWrite(connector))
            connector.Dispose();
    }

    /// <summary>
    ///     Closes a connector that can't be reused although the server is fine - typically a stream abandoned
    ///     before its end, which leaves unread data on the connection - and opens a replacement, so that the
    ///     pool keeps its capacity. Unlike returning an unhealthy connector, this does not mark the server down,
    ///     unless the replacement can't connect.
    /// </summary>
    public void Discard(Connector connector)
    {
        ArgumentNullException.ThrowIfNull(connector);

        connector.Dispose();

        if (_disposed || !IsConnected)
            return; // the pool will be refilled by the watchdog when it reconnects

        var replacement = new Connector(_server, _port, _useSsl, _validateServerCertificate);
        if (replacement.Connect())
        {
            if (!_pool.Writer.TryWrite(replacement))
                replacement.Dispose();
        }
        else
        {
            replacement.Dispose();
            MarkAsNotConnected();
        }
    }

    private bool _disposed;
    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;

        _cancellationTokenSource.Cancel();

        _watchDogTask.Wait();

        _watchDogTask.Dispose();

        _cancellationTokenSource.Dispose();

        // after the watchdog, which may have reconnected meanwhile: a disposed pool is never seen as connected,
        // so that an Aggregator doesn't keep choosing it
        IsConnected = false;

        ClosePool(reopen: false);
    }

    

    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;

        await _cancellationTokenSource.CancelAsync();

        await _watchDogTask.WaitAsync(CancellationToken.None);

        _watchDogTask.Dispose();

        _cancellationTokenSource.Dispose();

        // after the watchdog, which may have reconnected meanwhile: a disposed pool is never seen as connected,
        // so that an Aggregator doesn't keep choosing it
        IsConnected = false;

        ClosePool(reopen: false);
    }

    /// <summary>
    ///     Called when a connection loss is detected by external code before the internal watchdog task runs.
    /// </summary>
    public void MarkAsNotConnected()
    {
        // before closing the channel: see Get
        IsConnected = false;

        // a disposed pool stays closed (a connector given back after disposal can still mark it down)
        ClosePool(reopen: !_disposed);
    }
}