namespace PersistentStore;

public sealed class OrderedIndex : IIndex
{
    /// <summary>
    ///     Temporary storage while the index is built, released by <see cref="PostProcess" /> (null afterwards).
    ///     Chunks, never copied while the index is built (a growing list reallocates ever larger arrays, with a higher
    ///     peak: 20M items in one feed peaked at 3.25 GB with lists, 2.9 GB with chunks); a large initial capacity
    ///     would be kept for the index's whole life (100M entries held 5.3 GB).
    /// </summary>
    private ChunkedList<long>? _temporaryKeysList = new();

    private ChunkedList<IndexEntry>? _temporaryValuesList = new();

    private long[] _keys = [];

    private IndexEntry[] _values = [];

    public void Add(long key, IndexEntry newEntry)
    {
        // an Add after PostProcess starts from the current content, so a new PostProcess keeps it
        (_temporaryKeysList ??= new ChunkedList<long>(_keys)).Add(key);
        (_temporaryValuesList ??= new ChunkedList<IndexEntry>(_values)).Add(newEntry);
    }

    public void PostProcess()
    {
        if (_temporaryKeysList is null || _temporaryValuesList is null)
            return;

        _keys = _temporaryKeysList.ToArray();
        _values = _temporaryValuesList.ToArray();

        // drop the lists, not just Clear them: Clear keeps their capacity, as much memory as the arrays again
        _temporaryKeysList = null;
        _temporaryValuesList = null;

        ObjectCount = _keys.Length;

        Array.Sort(_keys, _values);
    }

    public int ObjectCount { get; private set; }
    public int NonUniqueKeys => 0;

    public List<IndexEntry> Get(long keyValue) => [.. Find(keyValue)];

    /// <summary>
    ///     The entries for the key, without allocation: a slice of the sorted entries (empty if none).
    /// </summary>
    public ReadOnlySpan<IndexEntry> Find(long keyValue)
    {
        var keys = _keys;

        // first position with a key >= keyValue
        int low = 0, high = keys.Length;
        while (low < high)
        {
            var mid = (int)((uint)(low + high) >> 1);
            if (keys[mid] < keyValue)
                low = mid + 1;
            else
                high = mid;
        }

        var end = low;
        while (end < keys.Length && keys[end] == keyValue)
            end++;

        return new ReadOnlySpan<IndexEntry>(_values, low, end - low);
    }

    public IEnumerable<KeyValuePair<long, IndexEntry>> GetAll()
    {
        for (var i = 0; i < _keys.Length; i++)
            yield return new KeyValuePair<long, IndexEntry>(_keys[i], _values[i]);
    }
}

/// <summary>
///     An append-only list in chunks: the first ones small, each new one twice the last, up to
///     <see cref="MaxChunkSize" />. Adding never copies; <see cref="ToArray" /> builds the final array once.
/// </summary>
internal sealed class ChunkedList<T>
{
    internal const int FirstChunkSize = 1_000_000;

    internal const int MaxChunkSize = 10_000_000;

    private readonly List<T[]> _chunks = [];
    private T[] _current = [];
    private int _used;
    private int _count;

    public ChunkedList()
    {
    }

    /// <summary>Starts with the given items.</summary>
    public ChunkedList(T[] items)
    {
        if (items.Length == 0)
            return;

        _current = (T[])items.Clone();
        _chunks.Add(_current);
        _used = items.Length;
        _count = items.Length;
    }

    public int Count => _count;

    public void Add(T item)
    {
        if (_used == _current.Length)
        {
            _current = new T[Math.Min(MaxChunkSize, Math.Max(FirstChunkSize, _current.Length * 2))];
            _chunks.Add(_current);
            _used = 0;
        }

        _current[_used++] = item;
        _count++;
    }

    public T[] ToArray()
    {
        var result = new T[_count];
        var position = 0;
        foreach (var chunk in _chunks)
        {
            var length = Math.Min(chunk.Length, _count - position);
            Array.Copy(chunk, 0, result, position, length);
            position += length;
        }

        return result;
    }
}
