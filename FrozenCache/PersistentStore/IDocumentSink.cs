namespace PersistentStore;

/// <summary>
///     Receives documents read in place (see <see cref="IDataStore.ReadByPrimaryKey" />): the span is valid only
///     during the call, so the sink copies what it keeps (typically into an answer being written).
/// </summary>
public interface IDocumentSink
{
    void Add(ReadOnlySpan<byte> document);
}
