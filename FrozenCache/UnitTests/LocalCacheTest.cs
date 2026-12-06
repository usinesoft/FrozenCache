using CacheClient.LocalCache;
using NUnit.Framework;

namespace UnitTests;

public class LocalCacheTest
{
    private static CachedItem NewItem(long key) => new() { PrimaryKey = key, Documents = [[0, 1, 2]] };

    [Test]
    public async Task KeepTrackOfItemsNotFoundInExternalSource()
    {
        int callsToExternalSource = 0;

        var cache = new LruLocalCache(_ =>
        {
            Interlocked.Increment(ref callsToExternalSource);
            return Task.FromResult<CachedItem?>(null);
        });

        var none = await cache.TryGetAsync(120);

        Assert.That(none, Is.Null);
        Assert.That(callsToExternalSource, Is.EqualTo(1));

        // The second time we ask for the same key, it should not call the external source again.
        none = await cache.TryGetAsync(120);
        Assert.That(none, Is.Null);
        Assert.That(callsToExternalSource, Is.EqualTo(1));

        var stats = cache.GetStatistics();
        Assert.That(stats.Calls, Is.EqualTo(2));
        Assert.That(stats.FoundInLocalCache, Is.EqualTo(1));
        Assert.That(stats.CallsToExternalCache, Is.EqualTo(1));
        Assert.That(stats.NotFoundInExternalCache, Is.EqualTo(1));
    }

    [Test]
    public async Task EvictionPolicyIsApplied()
    {
        int callsToExternalSource = 0;
        var cache = new LruLocalCache(key =>
        {
            Interlocked.Increment(ref callsToExternalSource);
            return Task.FromResult<CachedItem?>(NewItem(key));
        }, evictionLimit: 3, evictionCount: 1);

        // add 3 items to the cache
        await cache.TryGetAsync(1);
        await cache.TryGetAsync(2);
        await cache.TryGetAsync(3);

        Assert.That(callsToExternalSource, Is.EqualTo(3));

        // add a fourth item, this should trigger eviction of the first one (key=1)
        await cache.TryGetAsync(4);
        Assert.That(callsToExternalSource, Is.EqualTo(4));

        // [2, 3, 4] should be in the cache now, and 1 should have been evicted.

        // ask for the first item again, it should call the external source again because it was evicted
        var item1 = await cache.TryGetAsync(1);
        Assert.That(item1, Is.Not.Null);
        Assert.That(item1!.PrimaryKey, Is.EqualTo(1));
        Assert.That(callsToExternalSource, Is.EqualTo(5));

        // [3, 4, 1] should be in the cache now, and 2 should have been evicted.

        // ask for item 3, it should be in the cache
        var item3 = await cache.TryGetAsync(3);
        Assert.That(item3, Is.Not.Null);
        Assert.That(item3!.PrimaryKey, Is.EqualTo(3));
        Assert.That(callsToExternalSource, Is.EqualTo(5));

        var stats = cache.GetStatistics();
        Console.WriteLine(stats);
    }

    [Test]
    public async Task GetManyReturnsItemsInKeyOrderWithNullForMissingKeys()
    {
        var cache = new LruLocalCache(key => Task.FromResult<CachedItem?>(key % 2 == 0 ? NewItem(key) : null));

        await cache.TryGetAsync(4); // cached before the call, the others are fetched

        var items = await cache.GetManyAsync([4, 1, 2, 3, 2]);

        Assert.That(items.Select(i => i?.PrimaryKey), Is.EqualTo(new long?[] { 4, null, 2, null, 2 }));

        // everything is cached now, including the "not found" markers and the key requested twice
        var stats = cache.GetStatistics();
        var external = stats.CallsToExternalCache;
        items = await cache.GetManyAsync([1, 2, 3, 4]);
        Assert.That(items.Select(i => i?.PrimaryKey), Is.EqualTo(new long?[] { null, 2, null, 4 }));
        Assert.That(cache.GetStatistics().CallsToExternalCache, Is.EqualTo(external));
    }

    [Test]
    public async Task PendingFetchDoesNotBlockOtherCallers()
    {
        var slowFetch = new TaskCompletionSource<CachedItem?>(TaskCreationOptions.RunContinuationsAsynchronously);

        var cache = new LruLocalCache(key => key == 1 ? slowFetch.Task : Task.FromResult<CachedItem?>(NewItem(key)));

        await cache.TryGetAsync(2); // cached

        var pending = cache.TryGetAsync(1); // waits for the server
        Assert.That(pending.IsCompleted, Is.False);

        // a hit and another miss complete while the first fetch is still waiting
        var others = Task.WhenAll(cache.TryGetAsync(2), cache.TryGetAsync(3));
        Assert.That(await Task.WhenAny(others, Task.Delay(5_000)), Is.SameAs(others),
            "callers should not wait for another caller's fetch");
        Assert.That((await others).Select(i => i?.PrimaryKey), Is.EqualTo(new long?[] { 2, 3 }));
        Assert.That(pending.IsCompleted, Is.False);

        slowFetch.SetResult(NewItem(1));
        Assert.That((await pending)?.PrimaryKey, Is.EqualTo(1));
    }

    [Test]
    public async Task FetchStartedBeforeClearIsNotCached()
    {
        var calls = 0;
        var firstFetch = new TaskCompletionSource<CachedItem?>(TaskCreationOptions.RunContinuationsAsynchronously);

        var cache = new LruLocalCache(key =>
            Interlocked.Increment(ref calls) == 1 ? firstFetch.Task : Task.FromResult<CachedItem?>(NewItem(key)));

        var pending = cache.TryGetAsync(1);

        // a new version is announced while the fetch is in flight: what it returns may be stale
        cache.Clear();
        firstFetch.SetResult(NewItem(1));
        Assert.That((await pending)?.PrimaryKey, Is.EqualTo(1), "the caller still gets its result");

        await cache.TryGetAsync(1);
        Assert.That(calls, Is.EqualTo(2), "the stale result should not have been cached");

        await cache.TryGetAsync(1);
        Assert.That(calls, Is.EqualTo(2), "the fresh result should have been cached");
    }

    [Test]
    public async Task ConcurrentMissesOfTheSameKeyAreCachedOnce()
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var cache = new LruLocalCache(async key =>
        {
            await release.Task;
            return NewItem(key);
        }, evictionLimit: 100, evictionCount: 1);

        var callers = Enumerable.Range(0, 20).Select(_ => cache.TryGetAsync(7)).ToArray();
        release.SetResult();

        var results = await Task.WhenAll(callers);
        Assert.That(results.All(r => r?.PrimaryKey == 7), Is.True);

        var stats = cache.GetStatistics();
        Assert.That(stats.Calls, Is.EqualTo(20));
        Assert.That(stats.CallsToExternalCache, Is.EqualTo(20), "all missed before any fetch completed");

        await cache.TryGetAsync(7);
        Assert.That(cache.GetStatistics().CallsToExternalCache, Is.EqualTo(20), "cached once, then served locally");
    }

    [Test]
    public async Task ParallelCallersSeeConsistentResults()
    {
        var cache = new LruLocalCache(async key =>
        {
            await Task.Yield();
            return key % 3 == 0 ? null : NewItem(key);
        }, evictionLimit: 500, evictionCount: 50);

        await Parallel.ForAsync(0, 20_000, async (i, _) =>
        {
            long[] keys = [i % 1000, (i * 7) % 1000, (i * 13) % 1000];
            var items = await cache.GetManyAsync(keys);

            for (var k = 0; k < keys.Length; k++)
            {
                if (keys[k] % 3 == 0)
                    Assert.That(items[k], Is.Null);
                else
                    Assert.That(items[k]?.PrimaryKey, Is.EqualTo(keys[k]));
            }
        });

        var stats = cache.GetStatistics();
        Assert.That(stats.Calls, Is.EqualTo(60_000));
        Assert.That(stats.FoundInLocalCache + stats.CallsToExternalCache, Is.EqualTo(stats.Calls));
    }
}
