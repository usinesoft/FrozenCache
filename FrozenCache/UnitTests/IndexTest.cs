using NUnit.Framework;
using PersistentStore;

namespace UnitTests;

public class IndexTest
{
    [Test]
    [TestCase(0, 0, new long[] { 1, 2 })]
    [TestCase(3, 0, new long[] { 1, 2 })]
    [TestCase(1, 1, new long[] { 1, 2 })]
    [TestCase(1, 3, new long[] { 1, 1, 1, 2, -1, 4, 4 })]
    [TestCase(4, 2, new long[] { 1, 1, 1, 2, -1, 4, 4 })]
    [TestCase(-1, 1, new long[] { 1, 1, 1, 2, -1, 4, 4 })]
    public void TestDictionaryIndex(long key, int expectedCount, long[] keys)
    {
        var index = new DictionaryIndex();
        foreach (var k in keys)
        {
            index.Add(k, new IndexEntry());
        }

        index.PostProcess();

        var entriesForKey1 = index.Get(key);
        Assert.That(entriesForKey1.Count, Is.EqualTo(expectedCount), $"Key {key} should have {expectedCount} entries");

    }



    [Test]
    [TestCase(0, 0, new long[] { 1, 2 })]
    [TestCase(3, 0, new long[] { 1, 2 })]
    [TestCase(1, 1, new long[] { 1, 2 })]
    [TestCase(1, 3, new long[] { 1, 1, 1, 2, -1, 4, 4 })]
    [TestCase(4, 2, new long[] { 1, 1, 1, 2, -1, 4, 4 })]
    [TestCase(-1, 1, new long[] { 1, 1, 1, 2, -1, 4, 4 })]
    public void TestOrderedIndex(long key, int expectedCount, long[] keys)
    {
        var index = new OrderedIndex();
        foreach (var k in keys)
        {
            index.Add(k, new IndexEntry());
        }

        index.PostProcess();

        var entriesForKey1 = index.Get(key);
        Assert.That(entriesForKey1.Count, Is.EqualTo(expectedCount), $"Key {key} should have {expectedCount} entries");

    }

    [Test]
    public void DictionaryIndexGetAllReturnsEveryEntryIncludingDuplicates()
    {
        var index = new DictionaryIndex();
        var keys = new long[] { 1, 1, 1, 2, -1, 4, 4 };
        foreach (var k in keys) index.Add(k, new IndexEntry());

        index.PostProcess();

        var all = index.GetAll().Select(pair => pair.Key).OrderBy(k => k).ToList();
        var expected = keys.OrderBy(k => k).ToList();

        Assert.That(all, Is.EqualTo(expected), "GetAll should return one entry per Add call, including duplicate keys");
        Assert.That(all.Count, Is.EqualTo(index.ObjectCount));
    }

    [Test]
    public void OrderedIndexGetAllReturnsEveryEntryIncludingDuplicates()
    {
        var index = new OrderedIndex();
        var keys = new long[] { 1, 1, 1, 2, -1, 4, 4 };
        foreach (var k in keys) index.Add(k, new IndexEntry());

        index.PostProcess();

        var all = index.GetAll().Select(pair => pair.Key).OrderBy(k => k).ToList();
        var expected = keys.OrderBy(k => k).ToList();

        Assert.That(all, Is.EqualTo(expected), "GetAll should return one entry per Add call, including duplicate keys");
        Assert.That(all.Count, Is.EqualTo(index.ObjectCount));
    }

    private static IEnumerable<TestCaseData> FindCases()
    {
        long[] keys = [1, 1, 1, 2, -1, 4, 4, long.MinValue, long.MaxValue];
        foreach (var key in new long[] { 1, 2, -1, 4, 0, 3, 5, long.MinValue, long.MaxValue })
            yield return new TestCaseData(key, keys);
    }

    [TestCaseSource(nameof(FindCases))]
    public void FindReturnsExactlyTheEntriesOfTheKey(long key, long[] keys)
    {
        var entries = keys.Select(k => (Key: k, Entry: new IndexEntry { PrimaryKey = k })).ToList();
        var expected = entries.Where(e => e.Key == key).Select(e => e.Entry).ToList();

        var ordered = new OrderedIndex();
        var dictionary = new DictionaryIndex();
        foreach (var (k, entry) in entries)
        {
            ordered.Add(k, entry);
            dictionary.Add(k, entry);
        }
        ordered.PostProcess();
        dictionary.PostProcess();

        using (Assert.EnterMultipleScope())
        {
            Assert.That(ordered.Find(key).ToArray(), Is.EquivalentTo(expected), "ordered Find");
            Assert.That(ordered.Get(key), Is.EquivalentTo(expected), "ordered Get");
            Assert.That(dictionary.Find(key).ToArray(), Is.EquivalentTo(expected), "dictionary Find");
            Assert.That(dictionary.Get(key), Is.EquivalentTo(expected), "dictionary Get");
        }
    }

    [Test]
    public void FindOnAnEmptyIndexIsEmpty()
    {
        var ordered = new OrderedIndex();
        var dictionary = new DictionaryIndex();
        using (Assert.EnterMultipleScope())
        {
            Assert.That(ordered.Find(42).IsEmpty, Is.True);
            Assert.That(dictionary.Find(42).IsEmpty, Is.True);
            ordered.PostProcess();
            dictionary.PostProcess();
            Assert.That(ordered.Find(42).IsEmpty, Is.True);
            Assert.That(dictionary.Find(42).IsEmpty, Is.True);
        }
    }

    [Test]
    public void OrderedIndexKeepsItsContentWhenAddingAfterPostProcess()
    {
        var index = new OrderedIndex();
        index.Add(2, new IndexEntry());
        index.Add(1, new IndexEntry());
        index.PostProcess();

        index.Add(3, new IndexEntry());
        index.Add(1, new IndexEntry());
        index.PostProcess();

        using (Assert.EnterMultipleScope())
        {
            Assert.That(index.ObjectCount, Is.EqualTo(4));
            Assert.That(index.Find(1).Length, Is.EqualTo(2));
            Assert.That(index.Find(2).Length, Is.EqualTo(1));
            Assert.That(index.Find(3).Length, Is.EqualTo(1));
        }
    }

    [Test]
    public void FindDoesNotAllocate()
    {
        var ordered = new OrderedIndex();
        var dictionary = new DictionaryIndex();
        for (long k = 0; k < 1000; k++)
        {
            ordered.Add(k % 100, new IndexEntry());
            dictionary.Add(k, new IndexEntry());
        }
        dictionary.Add(7, new IndexEntry());
        ordered.PostProcess();
        dictionary.PostProcess();

        // warm up (JIT, tiering), then measure
        var total = 0;
        for (var round = 0; round < 2; round++)
        {
            var before = GC.GetAllocatedBytesForCurrentThread();
            for (long k = 0; k < 1000; k++)
                total += ordered.Find(k).Length + dictionary.Find(k).Length;
            var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
            if (round == 1)
                Assert.That(allocated, Is.Zero);
        }

        Assert.That(total, Is.EqualTo(2 * (1000 + 1001)));
    }

    [Test]
    public void OrderedIndexKeepsEveryEntryAcrossItsBuildChunks()
    {
        // entries added, then more again after PostProcess (the build chunks start at 1M entries)
        var index = new OrderedIndex();
        for (long k = 0; k < 10_000; k++)
            index.Add(k % 2500, new IndexEntry { PrimaryKey = k });
        index.PostProcess();

        for (long k = 10_000; k < 13_000; k++)
            index.Add(k % 2500, new IndexEntry { PrimaryKey = k });
        index.PostProcess();

        Assert.That(index.ObjectCount, Is.EqualTo(13_000));
        var all = index.GetAll().ToList();
        using (Assert.EnterMultipleScope())
        {
            Assert.That(all.Select(p => p.Value.PrimaryKey).Order(), Is.EqualTo(Enumerable.Range(0, 13_000).Select(i => (long)i)));
            Assert.That(all.All(p => p.Key == p.Value.PrimaryKey % 2500), Is.True);
            Assert.That(all.Select(p => p.Key), Is.Ordered);
            Assert.That(index.Find(7).ToArray().Select(e => e.PrimaryKey).Order(), Is.EqualTo(new long[] { 7, 2507, 5007, 7507, 10007, 12507 }));
        }
    }
}
