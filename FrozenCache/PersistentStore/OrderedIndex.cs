namespace PersistentStore;

public sealed class OrderedIndex : IIndex
{
    /// <summary>
    ///     Temporary storage while the index is built, released by <see cref="PostProcess" /> (null afterwards).
    ///     The lists grow as needed: a large initial capacity would be kept for the index's whole life.
    /// </summary>
    private List<long>? _temporaryKeysList = new();

    private List<IndexEntry>? _temporaryValuesList = new();

    private long[] _keys = [];

    private IndexEntry[] _values = [];

    public void Add(long key, IndexEntry newEntry)
    {
        // an Add after PostProcess starts from the current content, so a new PostProcess keeps it
        (_temporaryKeysList ??= new List<long>(_keys)).Add(key);
        (_temporaryValuesList ??= new List<IndexEntry>(_values)).Add(newEntry);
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
