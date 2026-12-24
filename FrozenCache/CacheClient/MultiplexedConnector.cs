using System.Buffers;
using System.Net.Sockets;
using MessagePack;
using Messages;

namespace CacheClient;

/// <summary>
///     A multiplexed connection to a server (see <see cref="Multiplexing" />): any number of callers may have point
///     requests in flight on it at once (get by primary key, ping), each answered by request id, in any order.
///     Requests sent while a write is in progress go out together in the next one. Thread-safe. Feeds and streams
///     need a classic <see cref="Connector" />.
///     <para>
///         A failure of the connection fails every request in flight with a <see cref="ConnectionClosedException" />
///         (or the I/O error), and the connector stays unusable (<see cref="IsHealthy" /> false): open a new one.
///     </para>
/// </summary>
public sealed class MultiplexedConnector(
    string host,
    int port,
    bool useSsl = false,
    bool validateServerCertificate = true) : IDisposable
{
    private TcpClient? _client;
    private Stream? _stream;

    private readonly object _sendLock = new();
    private byte[] _pending = [];
    private int _pendingLength;
    private byte[] _sending = [];
    private bool _writing;

    private readonly object _waitersLock = new();
    private readonly Dictionary<uint, Waiter> _waiters = new();
    private uint _nextId;
    private Exception? _failure;

    public string Address => $"{host}:{port}";

    public bool IsHealthy => _stream != null && Volatile.Read(ref _failure) == null;

    /// <summary>
    ///     Set by <see cref="Connect" /> when the server is reachable but closed the connection instead of accepting
    ///     multiplexing: an older server. Use classic connectors with it.
    /// </summary>
    public bool NotSupported { get; private set; }

    /// <summary>Why the last <see cref="Connect" /> returned false.</summary>
    public string? LastError { get; private set; }

    /// <summary>Requests in flight (sent or queued, not answered yet).</summary>
    public int InFlight
    {
        get
        {
            lock (_waitersLock)
            {
                return _waiters.Count;
            }
        }
    }

    /// <summary>
    ///     Connects and asks for multiplexing. False if the server can't be reached (<see cref="LastError" />) or does
    ///     not support it (<see cref="NotSupported" /> also set).
    /// </summary>
    public bool Connect()
    {
        if (_client != null) throw new InvalidOperationException("Already connected");

        var stream = ConnectionOpener.Open(host, port, useSsl, validateServerCertificate, out var client,
            out var error);
        if (stream == null)
        {
            LastError = error;
            client?.Dispose();
            return false;
        }

        try
        {
            stream.WriteMessageAsync(new MultiplexRequest(), CancellationToken.None).GetAwaiter().GetResult();

            Span<byte> header = stackalloc byte[8];
            stream.ReadExactly(header);
            if (BitConverter.ToInt32(header) != (int)MessageType.Multiplex || BitConverter.ToInt32(header[4..]) != 0)
                throw new EndOfStreamException("unexpected answer to the multiplexing request");
        }
        catch (Exception e) when (e is IOException or SocketException)
        {
            NotSupported = e is EndOfStreamException;
            LastError = NotSupported
                ? $"The server {Address} does not support multiplexed connections"
                : $"Could not open a multiplexed connection to {Address}: {e.Message}";
            stream.Dispose();
            client?.Dispose();
            return false;
        }

        _client = client;
        _stream = stream;
        _ = Task.Run(ReadLoopAsync);
        return true;
    }

    /// <summary>
    ///     The documents of the given primary keys (in no particular order). An error reported by the server throws a
    ///     <see cref="CacheException" />.
    /// </summary>
    public Task<List<byte[]>> QueryByPrimaryKey(string collection, params long[] keyValues)
    {
        if (keyValues.Length == 0)
            throw new ArgumentException("Value cannot be an empty collection.", nameof(keyValues));

        var waiter = new QueryWaiter();

        // QueryByPrimaryKey: [keys, collection name]
        var body = new MessagePackWriter();
        byte[]? bytes = null;
        try
        {
            body.WriteArrayHeader(2);
            body.WriteArrayHeader(keyValues.Length);
            foreach (var key in keyValues)
                body.WriteInt64(key);
            body.WriteString(collection);

            var length = (int)body.BytesWritten;
            bytes = ArrayPool<byte>.Shared.Rent(length);
            body.WriteTo(bytes.AsSpan(0, length));
            Send(MessageType.QueryByPrimaryKeyRequest, waiter, bytes.AsSpan(0, length));
        }
        finally
        {
            body.Dispose();
            if (bytes != null)
                ArrayPool<byte>.Shared.Return(bytes);
        }

        return waiter.Task;
    }

    /// <summary>
    ///     Set once the server answered that it does not serve queries by secondary index on this connection (an
    ///     older server): send them on a classic connector.
    /// </summary>
    public bool SecondaryQueriesNotServed { get; private set; }

    /// <summary>
    ///     The documents whose value at the index <paramref name="indexName" /> equals <paramref name="keyValue" />,
    ///     in one answer (<see cref="MessageType.QueryBySecondaryIndexRequest" />). An error reported by the server
    ///     (unknown collection or index, an answer over <see cref="Multiplexing.MaxAnswerBody" />, a server that does
    ///     not serve it: <see cref="SecondaryQueriesNotServed" />) throws a <see cref="CacheException" />.
    /// </summary>
    public async Task<List<byte[]>> QueryBySecondaryIndex(string collection, string indexName, long keyValue)
    {
        var waiter = new QueryWaiter();

        // [collection name, index name, key value]
        var body = new MessagePackWriter();
        byte[]? bytes = null;
        try
        {
            body.WriteArrayHeader(3);
            body.WriteString(collection);
            body.WriteString(indexName);
            body.WriteInt64(keyValue);

            var length = (int)body.BytesWritten;
            bytes = ArrayPool<byte>.Shared.Rent(length);
            body.WriteTo(bytes.AsSpan(0, length));
            Send(MessageType.QueryBySecondaryIndexRequest, waiter, bytes.AsSpan(0, length));
        }
        finally
        {
            body.Dispose();
            if (bytes != null)
                ArrayPool<byte>.Shared.Return(bytes);
        }

        try
        {
            return await waiter.Task.ConfigureAwait(false);
        }
        catch (CacheException e) when (e is not ConnectionClosedException &&
                                       e.Message.EndsWith(Multiplexing.NotServedSuffix, StringComparison.Ordinal))
        {
            SecondaryQueriesNotServed = true;
            throw;
        }
    }

    /// <summary>True if the server answers.</summary>
    public async Task<bool> Ping()
    {
        var waiter = new PingWaiter();
        Send(MessageType.Ping, waiter, []);

        try
        {
            return await waiter.Task.ConfigureAwait(false);
        }
        catch (Exception)
        {
            return false;
        }
    }

    /// <summary>
    ///     Registers the waiter and queues its frame; the caller that finds no write in progress writes, then keeps
    ///     writing what others queued meanwhile.
    /// </summary>
    private void Send(MessageType type, Waiter waiter, ReadOnlySpan<byte> body)
    {
        if (_stream == null)
            throw new InvalidOperationException(ErrorMessages.NotConnectedToServer);

        uint id;
        lock (_waitersLock)
        {
            if (_failure != null)
                throw Closed(_failure);

            id = ++_nextId;
            _waiters[id] = waiter;
        }

        var bodyLength = body.Length;
        bool write;
        lock (_sendLock)
        {
            var needed = _pendingLength + Multiplexing.HeaderSize + bodyLength;
            if (needed > _pending.Length)
            {
                var larger = ArrayPool<byte>.Shared.Rent(Math.Max(needed, Math.Max(4096, _pending.Length * 2)));
                _pending.AsSpan(0, _pendingLength).CopyTo(larger);
                if (_pending.Length > 0)
                    ArrayPool<byte>.Shared.Return(_pending);
                _pending = larger;
            }

            var frame = _pending.AsSpan(_pendingLength, Multiplexing.HeaderSize + bodyLength);
            Multiplexing.WriteHeader(frame, type, bodyLength, id);
            body.CopyTo(frame[Multiplexing.HeaderSize..]);
            _pendingLength += frame.Length;

            write = !_writing;
            _writing = true;
        }

        if (write)
            _ = WriteLoopAsync();
    }

    private async Task WriteLoopAsync()
    {
        try
        {
            while (true)
            {
                int length;
                lock (_sendLock)
                {
                    if (_pendingLength == 0)
                    {
                        _writing = false;
                        return;
                    }

                    (_sending, _pending) = (_pending, _sending);
                    length = _pendingLength;
                    _pendingLength = 0;
                }

                await _stream!.WriteAsync(_sending.AsMemory(0, length)).ConfigureAwait(false);
            }
        }
        catch (Exception e)
        {
            Fail(e);
        }
    }

    private async Task ReadLoopAsync()
    {
        var input = ArrayPool<byte>.Shared.Rent(64 * 1024);
        var start = 0;
        var end = 0;

        try
        {
            while (true)
            {
                while (end - start >= Multiplexing.HeaderSize)
                {
                    if (!Multiplexing.TryReadHeader(input.AsSpan(start), out var type, out var size, out var id) ||
                        size > Multiplexing.MaxAnswerBody)
                        throw new IOException("Invalid frame received on a multiplexed connection");

                    var frameLength = Multiplexing.HeaderSize + size;
                    if (end - start < frameLength)
                        break;

                    Waiter? waiter;
                    lock (_waitersLock)
                    {
                        _waiters.Remove(id, out waiter);
                    }

                    waiter?.Complete(type, input.AsMemory(start + Multiplexing.HeaderSize, size));
                    start += frameLength;
                }

                if (start > 0)
                {
                    input.AsSpan(start, end - start).CopyTo(input);
                    end -= start;
                    start = 0;
                }

                if (end >= Multiplexing.HeaderSize)
                {
                    Multiplexing.TryReadHeader(input, out _, out var pending, out _);
                    var needed = Multiplexing.HeaderSize + pending;
                    if (needed > input.Length)
                    {
                        var larger = ArrayPool<byte>.Shared.Rent(needed);
                        input.AsSpan(0, end).CopyTo(larger);
                        ArrayPool<byte>.Shared.Return(input);
                        input = larger;
                    }
                }

                var read = await _stream!.ReadAsync(input.AsMemory(end)).ConfigureAwait(false);
                if (read == 0)
                    throw new ConnectionClosedException($"The server {Address} closed the connection");

                end += read;
            }
        }
        catch (Exception e)
        {
            Fail(e);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(input);
        }
    }

    /// <summary>Fails every request in flight and every later one; closes the connection.</summary>
    private void Fail(Exception e)
    {
        List<Waiter> failed;
        lock (_waitersLock)
        {
            if (_failure != null)
                return;

            _failure = e;
            failed = [.. _waiters.Values];
            _waiters.Clear();
        }

        var error = Closed(e);
        foreach (var waiter in failed)
            waiter.Fail(error);

        _stream?.Dispose();
        _client?.Dispose();
    }

    private Exception Closed(Exception cause) =>
        cause is ConnectionClosedException or IOException or SocketException
            ? cause
            : new ConnectionClosedException($"The connection to {Address} is closed: {cause.Message}");

    public void Dispose()
    {
        Fail(new ObjectDisposedException(nameof(MultiplexedConnector)));
    }

    /// <summary>A request waiting for its answer; completed on the read loop, continued on the thread pool.</summary>
    private abstract class Waiter
    {
        public abstract void Complete(MessageType type, ReadOnlyMemory<byte> body);

        public abstract void Fail(Exception e);

        protected static CacheException Failure(MessageType type, ReadOnlyMemory<byte> body)
        {
            if (type == MessageType.StatusResponse)
            {
                var status = MessagePackSerializer.Deserialize<StatusResponse>(body.Span);
                return new CacheException($"Query failed: {status.ErrorMessage}");
            }

            return new CacheException($"Unexpected response type: {type}");
        }
    }

    private sealed class QueryWaiter : Waiter
    {
        private readonly TaskCompletionSource<List<byte[]>> _completion =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task<List<byte[]>> Task => _completion.Task;

        public override void Complete(MessageType type, ReadOnlyMemory<byte> body)
        {
            try
            {
                if (type != MessageType.QueryResponse)
                    throw Failure(type, body);

                // ResultWithData: [single answer, documents, collection name]
                var reader = new MessagePackReader(body);
                List<byte[]> documents;
                try
                {
                    reader.ReadArrayHeader();
                    reader.ReadBoolean();
                    var count = (int)reader.ReadArrayHeader();
                    documents = new List<byte[]>(count);
                    for (var i = 0; i < count; i++)
                        documents.Add(reader.ReadRaw((int)reader.ReadBinHeader()));
                }
                finally
                {
                    reader.Dispose();
                }

                _completion.TrySetResult(documents);
            }
            catch (Exception e)
            {
                _completion.TrySetException(e);
            }
        }

        public override void Fail(Exception e) => _completion.TrySetException(e);
    }

    private sealed class PingWaiter : Waiter
    {
        private readonly TaskCompletionSource<bool> _completion =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task<bool> Task => _completion.Task;

        public override void Complete(MessageType type, ReadOnlyMemory<byte> body) =>
            _completion.TrySetResult(type == MessageType.Ping);

        public override void Fail(Exception e) => _completion.TrySetException(e);
    }
}
