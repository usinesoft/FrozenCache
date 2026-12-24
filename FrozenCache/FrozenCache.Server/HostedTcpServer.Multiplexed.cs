using System.Buffers;
using System.Diagnostics;
using System.Net.Sockets;
using System.Text;
using MessagePack;
using Messages;
using Microsoft.Extensions.Logging;
using static System.String;

namespace FrozenCache.Server;

public partial class HostedTcpServer
{
    /// <summary>Largest answer body on a classic connection: the classic readers refuse more.</summary>
    private const int MaxClassicAnswerBody = 1024 * 1024;

    /// <summary>Answers gathered from one batch of requests are sent once they reach this size.</summary>
    private const int AnswerFlushSize = 1024 * 1024;

    /// <summary>
    ///     How long the requests of one batch run on the thread that received them before the rest of the batch moves
    ///     to the thread pool. With inline completions (see <see cref="SocketTuning" />) that thread polls other sockets
    ///     too, and they wait meanwhile.
    /// </summary>
    private static readonly TimeSpan InlineBatchTime = TimeSpan.FromTicks(500); // 50 µs

    /// <summary>
    ///     Serves a multiplexed connection (see <see cref="Multiplexing" />) until it closes. Every request that came
    ///     in together is answered at once, inline (point requests are short), into one buffer sent in one write.
    /// </summary>
    private async Task MultiplexedLoop(Stream stream, CancellationToken ct)
    {
        var input = ArrayPool<byte>.Shared.Rent(64 * 1024);
        var start = 0;
        var end = 0;
        var answers = new AnswerBuffer();
        var names = new CollectionNameCache();

        try
        {
            while (!ct.IsCancellationRequested)
            {
                var batchStart = Stopwatch.GetTimestamp();
                var inline = true;

                while (end - start >= Multiplexing.HeaderSize)
                {
                    if (!Multiplexing.TryReadHeader(input.AsSpan(start), out var type, out var size, out var id) ||
                        size > Multiplexing.MaxRequestBody)
                    {
                        Logger.LogWarning("Invalid frame on a multiplexed connection: closing it");
                        return;
                    }

                    var frameLength = Multiplexing.HeaderSize + size;
                    if (end - start < frameLength)
                        break;

                    HandleMultiplexed(type, id, input.AsMemory(start + Multiplexing.HeaderSize, size), answers,
                        names);
                    start += frameLength;

                    if (answers.Length >= AnswerFlushSize)
                    {
                        await stream.WriteAsync(answers.Written, ct);
                        answers.Clear();
                    }

                    if (inline && end - start >= Multiplexing.HeaderSize &&
                        Stopwatch.GetElapsedTime(batchStart) > InlineBatchTime)
                    {
                        // the answers so far go out now, the rest of the batch runs on the thread pool
                        if (answers.Length > 0)
                        {
                            await stream.WriteAsync(answers.Written, ct);
                            answers.Clear();
                        }

                        await Task.Yield();
                        inline = false;
                    }
                }

                if (answers.Length > 0)
                {
                    await stream.WriteAsync(answers.Written, ct);
                    answers.Clear();
                }

                // keep the partial frame at the start of the buffer, large enough for it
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

                var read = await stream.ReadAsync(input.AsMemory(end), ct);
                if (read == 0)
                {
                    Logger.LogInformation("Client disconnected");
                    return;
                }

                end += read;
            }
        }
        catch (Exception e) when (e is IOException or SocketException or ObjectDisposedException
                                      or OperationCanceledException)
        {
            Logger.LogInformation("Multiplexed connection closed: {Message}", e.Message);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(input);
            answers.Release();
        }
    }

    private void HandleMultiplexed(MessageType type, uint id, ReadOnlyMemory<byte> body, AnswerBuffer answers,
        CollectionNameCache names)
    {
        switch (type)
        {
            case MessageType.Ping:
                answers.BeginFrame(true);
                answers.EndFrame(MessageType.Ping, id);
                break;

            case MessageType.QueryByPrimaryKeyRequest:
                WriteQueryAnswer(body, answers, true, id, Multiplexing.MaxAnswerBody, names);
                break;

            case MessageType.QueryBySecondaryIndexRequest:
                WriteSecondaryIndexAnswer(body, answers, id, names);
                break;

            case MessageType.GetCollectionsDescriptionRequest:
                answers.BeginFrame(true);
                try
                {
                    MessagePackSerializer.Serialize(answers, Store.GetCollectionInformation());
                    answers.EndFrame(MessageType.CollectionsDescription, id);
                }
                catch (Exception e)
                {
                    answers.CancelFrame();
                    WriteStatus(answers, true, id, e.Message);
                }

                break;

            default:
                WriteStatus(answers, true, id, $"{type}{Multiplexing.NotServedSuffix}");
                break;
        }
    }

    /// <summary>
    ///     Answers a <see cref="MessageType.QueryBySecondaryIndexRequest" /> ([collection, index, key]) like a query
    ///     by primary key: one <see cref="ResultWithData" /> written straight from the store, or a failed
    ///     <see cref="StatusResponse" /> (also when the answer would pass <see cref="Multiplexing.MaxAnswerBody" />:
    ///     the client then streams it).
    /// </summary>
    private void WriteSecondaryIndexAnswer(ReadOnlyMemory<byte> body, AnswerBuffer answers, uint id,
        CollectionNameCache names)
    {
        answers.BeginFrame(true);
        try
        {
            var span = body.Span;
            string? collectionName = null;
            string? indexName = null;
            long keyValue;
            var reader = new MessagePackReader(span);
            try
            {
                if (reader.ReadArrayHeader() < 3)
                    throw new CacheException("Collection, index and key are required in a query by secondary index");

                if (!reader.TryReadNil())
                {
                    var length = (int)reader.ReadStringHeader();
                    collectionName = names.Get(span.Slice((int)reader.BytesConsumed, length));
                    reader.ReadRaw(length); // skips the name
                }

                indexName = reader.ReadString();
                keyValue = reader.ReadInt64();
            }
            finally
            {
                reader.Dispose();
            }

            if (IsNullOrWhiteSpace(collectionName))
                throw new CacheException(ErrorMessages.CollectionNameIsRequired);

            if (IsNullOrWhiteSpace(indexName))
                throw new CacheException("Index name is required");

            var metadata = Store.GetCollectionMetadata(collectionName) ??
                           throw new CacheException(ErrorMessages.CollectionDoesNotExist(collectionName));

            if (metadata.LastVersion == null)
                throw new CacheException(ErrorMessages.CollectionHasNoDataToStream(collectionName));

            answers.BeginDocuments();
            answers.MaxBody = Multiplexing.MaxAnswerBody;
            Store.ReadBySecondaryIndex(collectionName, indexName, keyValue, answers);
            answers.EndDocuments(collectionName);
            answers.EndFrame(MessageType.QueryResponse, id);
        }
        catch (Exception e)
        {
            answers.CancelFrame();
            WriteStatus(answers, true, id, e.Message);
        }
    }

    /// <summary>
    ///     Answers a <see cref="QueryByPrimaryKey" /> request: a <see cref="ResultWithData" /> written straight from
    ///     the store, or a failed <see cref="StatusResponse" />.
    /// </summary>
    private void WriteQueryAnswer(ReadOnlyMemory<byte> body, AnswerBuffer answers, bool tagged, uint id,
        int maxBody, CollectionNameCache names)
    {
        answers.BeginFrame(tagged);
        try
        {
            // [keys, collection name]: the name first, to find the collection, then the keys
            var span = body.Span;
            int keysStart;
            string? collectionName;
            var reader = new MessagePackReader(span);
            try
            {
                if (reader.ReadArrayHeader() < 2)
                    throw new CacheException("Collection name is required in QueryByPrimaryKey request");

                keysStart = (int)reader.BytesConsumed;
                reader.Skip();

                if (reader.TryReadNil())
                {
                    collectionName = null;
                }
                else
                {
                    var length = reader.ReadStringHeader();
                    collectionName = names.Get(span.Slice((int)reader.BytesConsumed, (int)length));
                }
            }
            finally
            {
                reader.Dispose();
            }

            if (IsNullOrWhiteSpace(collectionName))
                throw new CacheException("Collection name is required in QueryByPrimaryKey request");

            answers.BeginDocuments();

            var keys = new MessagePackReader(span[keysStart..]);
            try
            {
                var keyCount = keys.ReadArrayHeader();
                for (var i = 0; i < keyCount; i++)
                {
                    Store.ReadByPrimaryKey(collectionName, keys.ReadInt64(), answers);
                    if (answers.BodyLength > maxBody)
                        throw new CacheException(
                            $"The answer is larger than {maxBody} bytes: query fewer keys at a time");
                }
            }
            finally
            {
                keys.Dispose();
            }

            answers.EndDocuments(collectionName);
            answers.EndFrame(MessageType.QueryResponse, id);
        }
        catch (Exception e)
        {
            answers.CancelFrame();
            WriteStatus(answers, tagged, id, e.Message);
        }
    }

    private static void WriteStatus(AnswerBuffer answers, bool tagged, uint id, string errorMessage)
    {
        answers.BeginFrame(tagged);
        MessagePackSerializer.Serialize(answers, new StatusResponse { Success = false, ErrorMessage = errorMessage });
        answers.EndFrame(MessageType.StatusResponse, id);
    }

    /// <summary>
    ///     The last collection name read on a connection, so that a client querying one collection does not cost a
    ///     string per request.
    /// </summary>
    internal sealed class CollectionNameCache
    {
        private byte[] _bytes = [];
        private string? _name;

        public string Get(ReadOnlySpan<byte> utf8)
        {
            if (_name != null && utf8.SequenceEqual(_bytes))
                return _name;

            _bytes = utf8.ToArray();
            _name = Encoding.UTF8.GetString(utf8);
            return _name;
        }
    }
}
