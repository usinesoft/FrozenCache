using System.Buffers.Binary;

namespace Messages;

/// <summary>
///     Framing of a multiplexed connection, on which any number of point requests (get by primary key, query by
///     secondary index in one answer, ping, collections description) may be in flight, answered in any order.
///     <para>
///         The client opens it with a <see cref="MultiplexRequest" /> (classic 8-byte header, type
///         <see cref="MessageType.Multiplex" />, no body); the server echoes it. From then on, both ways, every frame
///         has a <see cref="HeaderSize" />-byte little-endian header: the message type with <see cref="TaggedFlag" />
///         set, the body length, and a request id chosen by the client, which the answer carries back. Bodies are the
///         usual MessagePack encodings. Feeds and streams are not served on such a connection.
///     </para>
///     A server that does not know <see cref="MessageType.Multiplex" /> closes the connection: the client then uses
///     classic connections.
/// </summary>
public static class Multiplexing
{
    /// <summary>Set in the message type of every frame of a multiplexed connection.</summary>
    public const int TaggedFlag = 0x4000_0000;

    /// <summary>Message type (with <see cref="TaggedFlag" />), body length, request id.</summary>
    public const int HeaderSize = 12;

    /// <summary>Largest request body the server accepts on a multiplexed connection.</summary>
    public const int MaxRequestBody = 1024 * 1024;

    /// <summary>Largest answer body on a multiplexed connection (a get of many keys).</summary>
    public const int MaxAnswerBody = 64 * 1024 * 1024;

    /// <summary>
    ///     End of the error message of a request a server does not serve on a multiplexed connection ("{type} is not
    ///     served ..."), older servers included: the client then sends it on a classic connection.
    /// </summary>
    public const string NotServedSuffix = " is not served on a multiplexed connection";

    public static void WriteHeader(Span<byte> destination, MessageType type, int bodyLength, uint requestId)
    {
        BinaryPrimitives.WriteInt32LittleEndian(destination, (int)type | TaggedFlag);
        BinaryPrimitives.WriteInt32LittleEndian(destination[4..], bodyLength);
        BinaryPrimitives.WriteUInt32LittleEndian(destination[8..], requestId);
    }

    /// <summary>
    ///     Reads a frame header. False if the flag is missing or the length is negative: the connection is broken.
    /// </summary>
    public static bool TryReadHeader(ReadOnlySpan<byte> source, out MessageType type, out int bodyLength,
        out uint requestId)
    {
        var rawType = BinaryPrimitives.ReadInt32LittleEndian(source);
        bodyLength = BinaryPrimitives.ReadInt32LittleEndian(source[4..]);
        requestId = BinaryPrimitives.ReadUInt32LittleEndian(source[8..]);
        type = (MessageType)(rawType & ~TaggedFlag);
        return (rawType & TaggedFlag) != 0 && bodyLength >= 0;
    }
}

/// <summary>
///     Opens a multiplexed connection (see <see cref="Multiplexing" />). No body; the server answers with the same
///     message.
/// </summary>
public class MultiplexRequest : IMessage
{
    public MessageType Type => MessageType.Multiplex;

    public override string ToString() => "MultiplexRequest";
}
