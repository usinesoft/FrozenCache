using System.Diagnostics;

namespace CacheClient.LocalCache;

/// <summary>
///     Local cache based on a less recently used eviction policy. It is thread safe and can be used in a multithreaded
///     environment.
///     The lock protects only the in-memory structures: items missing from the cache are fetched outside of it, so
///     concurrent callers never wait for each other's round trips to the server. Two callers missing the same key at
///     the same time may both fetch it; the first result is kept.
/// </summary>
/// <param name="fetchFunc">
///     Fetches one item from the external source; null (or an item without documents) if it doesn't exist there.
/// </param>
/// <param name="evictionLimit">Number of keys above which the least recently used ones are evicted.</param>
/// <param name="evictionCount">Number of keys evicted at once, so that eviction doesn't run on every new key.</param>
public class LruLocalCache(Func<long, Task<CachedItem?>> fetchFunc, int evictionLimit = 1_000_000, int evictionCount = 100)
{
    private readonly LruCachePolicy _evictionPolicy = new(evictionLimit, evictionCount);

    private readonly object _lock = new();

    /// <summary>
    ///     Incremented by <see cref="Clear" />. A fetch that started before a clear may have read data that is now
    ///     stale (e.g. from the previous version of the collection), so its result is not stored. Guarded by
    ///     <see cref="_lock" />.
    /// </summary>
    private long _generation;

    // statistics, updated with Interlocked outside the lock
    private long _calls;
    private long _foundInLocalCache;
    private long _callsToExternalCache;
    private long _notFoundInExternalCache;
    private long _ticksInExternalCalls;

    /// <summary>
    ///     A consistent-enough snapshot of the counters: each one is read atomically, but they may be updated
    ///     between two reads while queries are running.
    /// </summary>
    public CacheStatistics GetStatistics()
    {
        var callsToExternalCache = Interlocked.Read(ref _callsToExternalCache);
        var ticks = Interlocked.Read(ref _ticksInExternalCalls);

        return new CacheStatistics(
            Interlocked.Read(ref _calls),
            Interlocked.Read(ref _foundInLocalCache),
            callsToExternalCache,
            Interlocked.Read(ref _notFoundInExternalCache),
            callsToExternalCache > 0 ? (double)ticks / callsToExternalCache * 1000D / Stopwatch.Frequency : 0);
    }

    /// <summary>
    ///     Discards all cached entries, e.g. because the collection they belong to was fed a new version. Fetches
    ///     already in progress will not store their results.
    /// </summary>
    public void Clear()
    {
        lock (_lock)
        {
            _generation++;
            _evictionPolicy.Clear();
        }
    }

    /// <summary>
    ///     The item with this key, from the cache or else from the external source; null if it doesn't exist.
    /// </summary>
    public async Task<CachedItem?> TryGetAsync(long key)
    {
        var items = await GetManyAsync([key]);
        return items[0];
    }

    /// <summary>
    ///     The items with these keys, in the same order, with null for a key that doesn't exist. Keys missing from
    ///     the cache are fetched concurrently from the external source, without holding the lock, then cached
    ///     (including a "not found" marker for those that don't exist, to avoid fetching them again).
    /// </summary>
    public async Task<CachedItem?[]> GetManyAsync(IReadOnlyList<long> keys)
    {
        ArgumentNullException.ThrowIfNull(keys);

        var result = new CachedItem?[keys.Count];

        // the keys are read only here: the caller's array may change while the missing ones are fetched
        List<(int Position, long Key)>? missing = null;
        long generation;

        lock (_lock)
        {
            generation = _generation;

            for (var i = 0; i < keys.Count; i++)
            {
                var key = keys[i];
                var cached = _evictionPolicy.TryGet(key);
                if (cached == null)
                    (missing ??= []).Add((i, key));
                else if (!cached.IsNotFoundMarker)
                    result[i] = cached;
            }
        }

        var missingCount = missing?.Count ?? 0;
        Interlocked.Add(ref _calls, keys.Count);
        Interlocked.Add(ref _foundInLocalCache, keys.Count - missingCount);

        if (missing == null)
            return result;

        Interlocked.Add(ref _callsToExternalCache, missingCount);

        var fetched = missingCount == 1
            ? [await TimedFetch(missing[0].Key)]
            : await Task.WhenAll(missing.Select(m => TimedFetch(m.Key)));

        var notFound = 0;

        lock (_lock)
        {
            // after a Clear the fetched items may be stale: they are returned to this caller (as an uncached
            // query during a version change would), but not cached
            var store = generation == _generation;

            for (var j = 0; j < fetched.Length; j++)
            {
                var (position, key) = missing[j];
                var item = fetched[j] is { IsNotFoundMarker: false } found ? found : null;

                result[position] = item;

                if (item == null)
                    notFound++;

                // already there if another caller (or the same key earlier in this call) fetched it meanwhile
                if (store && _evictionPolicy.TryGet(key) == null)
                    _evictionPolicy.AddNew(item ?? new CachedItem { PrimaryKey = key });
            }
        }

        if (notFound > 0)
            Interlocked.Add(ref _notFoundInExternalCache, notFound);

        return result;
    }

    private async Task<CachedItem?> TimedFetch(long key)
    {
        var start = Stopwatch.GetTimestamp();
        try
        {
            return await fetchFunc(key);
        }
        finally
        {
            Interlocked.Add(ref _ticksInExternalCalls, Stopwatch.GetTimestamp() - start);
        }
    }
}
