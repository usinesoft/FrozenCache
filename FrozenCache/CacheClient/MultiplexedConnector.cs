using System.Buffers;
using System.Diagnostics;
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
///     <para>
///         Callers resume on the thread pool, one hop after the read loop. With <paramref name="inlineCompletions" />,
///         the answers that came in one read resume their callers on the read loop itself, one after the other (after
///         <see cref="InlineBatchTime" /> on one read, the rest resume on the thread pool): about 10 µs less per request
///         for a lone caller, and the requests they send meanwhile go out together. A caller must then not block
///         between two awaits (<c>.Result</c>, <c>Wait()</c>, a lock held long): it would hold up every answer of that
///         connection, its own next one included, which never comes. A failure always resumes on the thread pool.
///     </para>
/// </summary>
public sealed class MultiplexedConnector(
    string host,
    int port,
    bool useSsl = false,
    bool validateServerCertificate = true,
    bool inlineCompletions = false) : IDisposable
{
    /// <summary>
    ///     With inline completions, the time the read loop spends resuming the callers of one read before it hands
    ///     the rest to the thread pool.
    /// </summary>
    public static readonly TimeSpan InlineBatchTime = TimeSpan.FromMicroseconds(50);

    private static readonly long InlineBatchTicks =
        Math.Max(1, (long)(InlineBatchTime.TotalSeconds * Stopwatch.Frequency));

    /// <summary>True if callers resume on the read loop (see the class remarks).</summary>
    public bool InlineCompletions => inlineCompletions;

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
        var waiter = SendSecondaryIndexQuery(collection, indexName, keyValue);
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

    /// <summary>Sends a query by secondary index: [collection name, index name, key value].</summary>
    private QueryWaiter SendSecondaryIndexQuery(string collection, string indexName, long keyValue)
    {
        var waiter = new QueryWaiter();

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

        return waiter;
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

    /// <summary>
    ///     Takes the writer while the read loop resumes callers inline, so the requests they send meanwhile are only
    ///     queued, and go out together when it starts the write loop after them. False if a write is in progress: it
    ///     takes them anyway once done.
    /// </summary>
    private bool HoldWrites()
    {
        lock (_sendLock)
        {
            if (_writing)
                return false;

            _writing = true;
            return true;
        }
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
        var readAt = 0L;
        var held = false;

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

                    // the answers of one read resume inline until InlineBatchTime has passed, then on the thread pool
                    var inline = inlineCompletions && Stopwatch.GetTimestamp() - readAt < InlineBatchTicks;
                    if (inline && waiter != null && !held)
                        held = HoldWrites();
                    waiter?.Complete(type, input.AsMemory(start + Multiplexing.HeaderSize, size), inline);
                    start += frameLength;
                }

                if (held)
                {
                    // the requests the resumed callers sent meanwhile, in one write
                    held = false;
                    _ = WriteLoopAsync();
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
                if (inlineCompletions)
                    readAt = Stopwatch.GetTimestamp();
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

    /// <summary>
    ///     A request waiting for its answer: its answer is read on the read loop, and its caller resumed there
    ///     (inline completions) or on the thread pool, where the waiter is its own work item (no allocation).
    /// </summary>
    private abstract class Waiter : IThreadPoolWorkItem
    {
        private Exception? _error;

        /// <summary>Reads the answer (on the read loop, which reuses its buffer after) and resumes the caller.</summary>
        public void Complete(MessageType type, ReadOnlyMemory<byte> body, bool inline)
        {
            try
            {
                Accept(type, body);
            }
            catch (Exception e)
            {
                _error = e;
            }

            if (inline)
                Execute();
            else
                ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);
        }

        /// <summary>Fails the request; the caller resumes on the thread pool, never on the failing thread.</summary>
        public void Fail(Exception e)
        {
            _error = e;
            ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);
        }

        public void Execute()
        {
            if (_error != null)
                SetException(_error);
            else
                SetResult();
        }

        /// <summary>Reads the answer and keeps the result; throws if it is an error.</summary>
        protected abstract void Accept(MessageType type, ReadOnlyMemory<byte> body);

        protected abstract void SetResult();

        protected abstract void SetException(Exception e);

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
        // continuations run where the result is set: the read loop or this waiter's work item
        private readonly TaskCompletionSource<List<byte[]>> _completion = new();

        private List<byte[]>? _documents;

        public Task<List<byte[]>> Task => _completion.Task;

        protected override void Accept(MessageType type, ReadOnlyMemory<byte> body)
        {
            if (type != MessageType.QueryResponse)
                throw Failure(type, body);

            // ResultWithData: [single answer, documents, collection name]
            var reader = new MessagePackReader(body);
            try
            {
                reader.ReadArrayHeader();
                reader.ReadBoolean();
                var count = (int)reader.ReadArrayHeader();
                var documents = new List<byte[]>(count);
                for (var i = 0; i < count; i++)
                    documents.Add(reader.ReadRaw((int)reader.ReadBinHeader()));
                _documents = documents;
            }
            finally
            {
                reader.Dispose();
            }
        }

        protected override void SetResult() => _completion.TrySetResult(_documents!);

        protected override void SetException(Exception e) => _completion.TrySetException(e);
    }

    private sealed class PingWaiter : Waiter
    {
        private readonly TaskCompletionSource<bool> _completion = new();

        private bool _answered;

        public Task<bool> Task => _completion.Task;

        protected override void Accept(MessageType type, ReadOnlyMemory<byte> body) =>
            _answered = type == MessageType.Ping;

        protected override void SetResult() => _completion.TrySetResult(_answered);

        protected override void SetException(Exception e) => _completion.TrySetException(e);
    }
}
