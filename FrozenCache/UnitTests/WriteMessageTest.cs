using Messages;
using NUnit.Framework;

namespace UnitTests;

/// <summary>
/// <see cref="StreamingHelper.WriteMessageAsync"/> when the stream completes its writes later: the bytes being sent
/// must not depend on the thread the method resumes on, nor change when the same thread writes the next message
/// meanwhile (it serializes into a thread-static buffer).
/// </summary>
public class WriteMessageTest
{
    /// <summary>Takes the bytes only after a delay, as a socket or TLS stream with a full send buffer would.</summary>
    private sealed class SlowStream : Stream
    {
        public MemoryStream Received { get; } = new();

        public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            await Task.Delay(20, cancellationToken);
            Received.Write(buffer.Span);
        }

        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override bool CanRead => false;
        public override bool CanSeek => false;
        public override bool CanWrite => true;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
    }

    [Test]
    [CancelAfter(10_000)]
    public async Task MessagesWrittenOneAfterTheOtherOnOneThreadKeepTheirOwnBytes(CancellationToken token)
    {
        var streams = Enumerable.Range(0, 50).Select(_ => new SlowStream()).ToArray();

        // started on this thread one after the other, each still pending when the next one is serialized
        var writes = streams.Select((s, i) =>
            s.WriteMessageAsync(new StatusResponse { Success = false, ErrorMessage = $"message {i}" }, token)).ToArray();
        await Task.WhenAll(writes);

        for (var i = 0; i < streams.Length; i++)
        {
            var received = streams[i].Received;
            received.Position = 0;
            var message = await received.ReadMessageAsync(token);

            Assert.That(message, Is.InstanceOf<StatusResponse>());
            Assert.That(((StatusResponse)message!).ErrorMessage, Is.EqualTo($"message {i}"));
            Assert.That(received.Position, Is.EqualTo(received.Length), "one message, nothing else");
        }
    }
}
