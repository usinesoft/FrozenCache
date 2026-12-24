using System.Buffers;
using System.Diagnostics;
using MessagePack;
// ReSharper disable MethodHasAsyncOverload
// ReSharper disable MethodSupportsCancellation
#pragma warning disable S6966

namespace Messages;

public static class StreamingHelper
{

    [ThreadStatic]
    static MemoryStream? _memoryStream;

    [ThreadStatic]
    static byte[]? _buffer;

    public static async Task WriteMessageAsync(this Stream? stream, IMessage message, CancellationToken ct)
    {
        if(stream is null)
            return; 

        if (_memoryStream == null)
        {
            _buffer = new byte[1024 * 1024];
            _memoryStream = new MemoryStream(_buffer);
        }


        _memoryStream.Seek(0, SeekOrigin.Begin);

        // The body is serialized into this thread's buffer, then copied with its header into a frame of its own,
        // sent in one write: the thread-static buffer must not be used across an await (the method may resume on
        // another thread, and while a send is pending this thread may serialize the next message into it).
        byte[]? frame = null;
        try
        {


            switch (message.Type)
            {
                case MessageType.Ping:
                case MessageType.GetCollectionsDescriptionRequest:
                case MessageType.Multiplex:
                    // messages that do not have body
                    break;

                case MessageType.BeginFeedRequest:
                    MessagePackSerializer.Serialize(_memoryStream, message as BeginFeedRequest);
                    break;
                case MessageType.CreateCollectionRequest:
                    MessagePackSerializer.Serialize(_memoryStream, message as CreateCollectionRequest);
                    break;
                case MessageType.DropCollectionRequest:
                    MessagePackSerializer.Serialize(_memoryStream, message as DropCollectionRequest);
                    break;
                case MessageType.StatusResponse:
                    MessagePackSerializer.Serialize(_memoryStream, message as StatusResponse);
                    break;
                case MessageType.QueryByPrimaryKeyRequest:
                    MessagePackSerializer.Serialize(_memoryStream, message as QueryByPrimaryKey);
                    break;
                case MessageType.QueryResponse:
                    MessagePackSerializer.Serialize(_memoryStream, message as ResultWithData);
                    break;
                case MessageType.CollectionsDescription:
                    MessagePackSerializer.Serialize(_memoryStream, message as CollectionsDescription);
                    break;
                case MessageType.StreamAllDataRequest:
                    MessagePackSerializer.Serialize(_memoryStream, message as StreamAllDataRequest);
                    break;
                case MessageType.StreamBySecondaryIndexRequest:
                    MessagePackSerializer.Serialize(_memoryStream, message as StreamBySecondaryIndexRequest);
                    break;
                default:
                    throw new NotSupportedException("Unknown message type to stream");
            }

            

            var size = message.Type is MessageType.Ping or MessageType.Multiplex ? 0 : (int)_memoryStream.Position;

            frame = ArrayPool<byte>.Shared.Rent(8 + size);
            BitConverter.TryWriteBytes(frame.AsSpan(0, 4), (int)message.Type);
            BitConverter.TryWriteBytes(frame.AsSpan(4, 4), size);
            _buffer.AsSpan(0, size).CopyTo(frame.AsSpan(8));

            // for rented arrays, we need to ensure we write the exact size
            await stream.WriteAsync(frame.AsMemory(0, 8 + size), ct);
        }
        finally
        {
            if (frame != null)
                ArrayPool<byte>.Shared.Return(frame);
        }
            
    }

    public static async ValueTask<IMessage?> ReadMessageAsync(this Stream stream, CancellationToken ct)
    {

        var header = ArrayPool<byte>.Shared.Rent(8);
        try
        {
                
            await stream.ReadRawMessage(header,8, ct);
                
            MessageType messageType = (MessageType)BitConverter.ToInt32(header, 0);

            Debug.Print($"message received:{Enum.GetName(typeof(MessageType), messageType)}");

            int size = BitConverter.ToInt32(header, 4);

            if (size is < 0 or > 1024 * 1024) // Arbitrary limit to prevent too large requests
            {
                throw new InvalidOperationException("Invalid request size.");
            }
                
            var buffer = ArrayPool<byte>.Shared.Rent(size);
            try
            {
                await stream.ReadRawMessage(buffer,size, ct);
                    
                return messageType switch
                {
                    // first the empty messages that do not have body so they do not need deserialization
                    MessageType.Ping => new PingMessage(),
                    MessageType.GetCollectionsDescriptionRequest => new GetCollectionsDescriptionRequest(),
                    MessageType.Multiplex => new MultiplexRequest(),
                    MessageType.CollectionsDescription => MessagePackSerializer.Deserialize<CollectionsDescription>(buffer.AsSpan(0, size)),
                    MessageType.BeginFeedRequest => MessagePackSerializer.Deserialize<BeginFeedRequest>(buffer.AsSpan(0, size)),
                    MessageType.CreateCollectionRequest => MessagePackSerializer.Deserialize<CreateCollectionRequest>(buffer),
                    MessageType.DropCollectionRequest => MessagePackSerializer.Deserialize<DropCollectionRequest>(buffer),
                    MessageType.StatusResponse => MessagePackSerializer.Deserialize<StatusResponse>(buffer),
                    MessageType.QueryByPrimaryKeyRequest => MessagePackSerializer.Deserialize<QueryByPrimaryKey>(buffer),
                    MessageType.QueryResponse => MessagePackSerializer.Deserialize<ResultWithData>(buffer),
                    MessageType.StreamAllDataRequest => MessagePackSerializer.Deserialize<StreamAllDataRequest>(buffer.AsSpan(0, size)),
                    MessageType.StreamBySecondaryIndexRequest => MessagePackSerializer.Deserialize<StreamBySecondaryIndexRequest>(buffer.AsSpan(0, size)),
                    _ => throw new InvalidOperationException($"Unknown message type: {messageType}")
                };
            }
            catch(Exception)
            {
                // connection closed, ignore
                return null;
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }

        }
        catch (Exception)
        {
            // connection closed, ignore
            return null;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(header);
        }

    }

    /// <summary>
    /// 
    /// </summary>
    /// <param name="stream"></param>
    /// <param name="buffer"></param>
    /// <param name="size"></param>
    /// <param name="ct"></param>
    /// <returns></returns>
    /// <exception cref="InvalidOperationException"></exception>
    private static async ValueTask ReadRawMessage(this Stream stream, byte[] buffer, int size, CancellationToken ct)
    {
        int totalBytesRead = 0;
        
        while (totalBytesRead < size)
        {
            int read = await stream.ReadAsync(buffer, totalBytesRead, size - totalBytesRead, ct);
            if (read == 0)
            {
                throw new InvalidOperationException(
                    "Client disconnected while reading data.");
            }

            totalBytesRead += read;
        }
    }


}