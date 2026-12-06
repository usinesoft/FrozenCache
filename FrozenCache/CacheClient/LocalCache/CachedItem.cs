namespace CacheClient.LocalCache;

public class CachedItem
{
    /// <summary>
    ///     The documents with this primary key: usually one, but a primary key may match several. None in a "not
    ///     found" marker, which the cache keeps to avoid asking the server again for a key that doesn't exist.
    /// </summary>
    public IReadOnlyList<byte[]> Documents { get; init; } = [];

    public required long PrimaryKey { get; init; }

    public bool IsNotFoundMarker => Documents.Count == 0;
}
