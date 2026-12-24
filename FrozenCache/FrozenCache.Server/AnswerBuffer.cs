using System.Buffers;
using System.Buffers.Binary;
using System.Text;
using Messages;
using PersistentStore;

namespace FrozenCache.Server;

/// <summary>
///     Answers being written to one connection, one after the other, sent in one write. Each answer is a frame: a
///     classic 8-byte header, or a multiplexed one (<see cref="Multiplexing" />). A query answer
///     (<see cref="ResultWithData" />) is written by hand, the documents copied straight from the mapped files
///     (<see cref="IDocumentSink" />): the same MessagePack bytes as the serializer's, without an array per document.
///     Not thread-safe: one per connection, used by its read loop.
/// </summary>
internal sealed class AnswerBuffer : IBufferWriter<byte>, IDocumentSink
{
    private const int InitialSize = 64 * 1024;

    private byte[] _buffer = ArrayPool<byte>.Shared.Rent(InitialSize);
    private int _length;

    private int _frameStart = -1;
    private bool _tagged;

    private int _countPosition;
    private int _documentCount;

    /// <summary>Bytes written, whole frames only once <see cref="EndFrame" /> was called.</summary>
    public int Length => _length;

    public ReadOnlyMemory<byte> Written => _buffer.AsMemory(0, _length);

    /// <summary>Body length of the frame being written.</summary>
    public int BodyLength => _length - _frameStart - (_tagged ? Multiplexing.HeaderSize : 8);

    public void Clear()
    {
        _length = 0;
        _frameStart = -1;

        // do not keep a buffer grown for one large answer
        if (_buffer.Length > 4 * 1024 * 1024)
        {
            ArrayPool<byte>.Shared.Return(_buffer);
            _buffer = ArrayPool<byte>.Shared.Rent(InitialSize);
        }
    }

    /// <summary>Starts a frame; its header is written by <see cref="EndFrame" />.</summary>
    public void BeginFrame(bool tagged)
    {
        _frameStart = _length;
        _tagged = tagged;
        MaxBody = int.MaxValue;
        var headerSize = tagged ? Multiplexing.HeaderSize : 8;
        GetSpan(headerSize);
        Advance(headerSize);
    }

    public void EndFrame(MessageType type, uint requestId)
    {
        var header = _buffer.AsSpan(_frameStart);
        if (_tagged)
        {
            Multiplexing.WriteHeader(header, type, BodyLength, requestId);
        }
        else
        {
            BinaryPrimitives.WriteInt32LittleEndian(header, (int)type);
            BinaryPrimitives.WriteInt32LittleEndian(header[4..], BodyLength);
        }

        _frameStart = -1;
    }

    /// <summary>Drops the frame being written (an error found while writing it).</summary>
    public void CancelFrame()
    {
        if (_frameStart >= 0)
            _length = _frameStart;
        _frameStart = -1;
    }

    /// <summary>
    ///     Starts the body of a <see cref="ResultWithData" /> with <see cref="ResultWithData.SingleAnswer" /> set: a
    ///     3-element array, true, then the documents' array with a 32-bit count (patched by
    ///     <see cref="EndDocuments" />: valid MessagePack, if not the shortest form).
    /// </summary>
    public void BeginDocuments()
    {
        var span = GetSpan(7);
        span[0] = 0x93; // fixarray, 3 elements
        span[1] = 0xc3; // true
        span[2] = 0xdd; // array 32
        _countPosition = _length + 3;
        _documentCount = 0;
        Advance(7);
    }

    /// <summary>
    ///     Largest body of the frame being written: <see cref="Add" /> refuses a document that would pass it (a
    ///     <see cref="CacheException" /> whose message contains "larger than"), so a key with very many documents
    ///     fails before the buffer grows. Reset by <see cref="BeginFrame" />.
    /// </summary>
    public int MaxBody { get; set; } = int.MaxValue;

    /// <summary>One document of the answer, as MessagePack bin.</summary>
    public void Add(ReadOnlySpan<byte> document)
    {
        var length = document.Length;
        if ((long)BodyLength + length + 5 > MaxBody)
            throw new CacheException($"The answer is larger than {MaxBody} bytes");

        var span = GetSpan(length + 5);
        int header;
        if (length <= byte.MaxValue)
        {
            span[0] = 0xc4;
            span[1] = (byte)length;
            header = 2;
        }
        else if (length <= ushort.MaxValue)
        {
            span[0] = 0xc5;
            BinaryPrimitives.WriteUInt16BigEndian(span[1..], (ushort)length);
            header = 3;
        }
        else
        {
            span[0] = 0xc6;
            BinaryPrimitives.WriteUInt32BigEndian(span[1..], (uint)length);
            header = 5;
        }

        document.CopyTo(span[header..]);
        Advance(header + length);
        _documentCount++;
    }

    /// <summary>Ends the documents and writes the collection name, the last field.</summary>
    public void EndDocuments(string? collectionName)
    {
        BinaryPrimitives.WriteUInt32BigEndian(_buffer.AsSpan(_countPosition), (uint)_documentCount);

        if (collectionName is null)
        {
            GetSpan(1)[0] = 0xc0;
            Advance(1);
            return;
        }

        var byteCount = Encoding.UTF8.GetByteCount(collectionName);
        var span = GetSpan(byteCount + 5);
        int header;
        if (byteCount < 32)
        {
            span[0] = (byte)(0xa0 | byteCount);
            header = 1;
        }
        else if (byteCount <= byte.MaxValue)
        {
            span[0] = 0xd9;
            span[1] = (byte)byteCount;
            header = 2;
        }
        else if (byteCount <= ushort.MaxValue)
        {
            span[0] = 0xda;
            BinaryPrimitives.WriteUInt16BigEndian(span[1..], (ushort)byteCount);
            header = 3;
        }
        else
        {
            span[0] = 0xdb;
            BinaryPrimitives.WriteUInt32BigEndian(span[1..], (uint)byteCount);
            header = 5;
        }

        Encoding.UTF8.GetBytes(collectionName, span[header..]);
        Advance(header + byteCount);
    }

    public void Advance(int count) => _length += count;

    public Memory<byte> GetMemory(int sizeHint = 0)
    {
        Ensure(sizeHint);
        return _buffer.AsMemory(_length);
    }

    public Span<byte> GetSpan(int sizeHint = 0)
    {
        Ensure(sizeHint);
        return _buffer.AsSpan(_length);
    }

    private void Ensure(int sizeHint)
    {
        var needed = _length + Math.Max(sizeHint, 1);
        if (needed <= _buffer.Length)
            return;

        var larger = ArrayPool<byte>.Shared.Rent(Math.Max(needed, _buffer.Length * 2));
        _buffer.AsSpan(0, _length).CopyTo(larger);
        ArrayPool<byte>.Shared.Return(_buffer);
        _buffer = larger;
    }

    public void Release()
    {
        ArrayPool<byte>.Shared.Return(_buffer);
        _buffer = [];
        _length = 0;
    }
}
