using System.Text;
using CacheClient;
using FrozenCache.Server;
using Messages;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;
using NUnit.Framework;
using PersistentStore;

namespace UnitTests;

/// <summary>
/// Queries by primary key through the <see cref="Aggregator"/>: when the local cache is used, and how failures
/// are handled.
/// </summary>
public class AggregatorPrimaryKeyQueryTest
{
    private const string StoreName = "teststore_aggregatorprimarykeyquery";

    private HostedTcpServer? _server;
    private DataStore _store = null!;

    [TearDown]
    public void Clean()
    {
        _server?.StopAsync(CancellationToken.None).GetAwaiter().GetResult();
        _store.Dispose();
        DataStore.Drop(StoreName);
    }

    [SetUp]
    public void Setup()
    {
        DataStore.Drop(StoreName);

        // the dictionary index keeps every document of a duplicate primary key
        _store = new DataStore(StoreName, IndexType.Dictionary);
        _store.Open();

        var logger = new Mock<ILogger<HostedTcpServer>>();
        var configuration = new Mock<IOptions<ServerSettings>>();
        configuration.Setup(x => x.Value).Returns(new ServerSettings { Port = 0 });

        _server = new HostedTcpServer(_store, logger.Object, configuration.Object);
        _server.StartAsync(CancellationToken.None);

        _store.CreateCollection(new CollectionMetadata("persons", "id"));
        _store.FeedCollection("persons", "v001",
        [
            new Item(Encoding.UTF8.GetBytes("one"), 1),
            new Item(Encoding.UTF8.GetBytes("two"), 2),
            new Item(Encoding.UTF8.GetBytes("two again"), 2), // duplicate primary key
            new Item(Encoding.UTF8.GetBytes("three"), 3)
        ]);
    }

    private Aggregator NewAggregator() => new(2, false, true, 10_000, ("localhost", _server!.Port));

    private static string[] AsText(List<byte[]> documents) =>
        documents.Select(d => Encoding.UTF8.GetString(d)).Order().ToArray();

    [Test]
    public async Task OnlySingleKeyQueriesUseTheLocalCache()
    {
        using var aggregator = NewAggregator();
        aggregator.ConfigureLocalCache("persons", 1000);

        var several = await aggregator.QueryRawDataByPrimaryKey("persons", 1, 3, 99);
        Assert.That(AsText(several), Is.EqualTo(new[] { "one", "three" }));
        Assert.That(aggregator.GetStatistics()["persons"].Calls, Is.Zero,
            "a query for several keys should go straight to the server");

        await aggregator.QueryRawDataByPrimaryKey("persons", 1);
        var single = await aggregator.QueryRawDataByPrimaryKey("persons", 1);
        Assert.That(AsText(single), Is.EqualTo(new[] { "one" }));

        var statistics = aggregator.GetStatistics()["persons"];
        Assert.That(statistics.Calls, Is.EqualTo(2));
        Assert.That(statistics.FoundInLocalCache, Is.EqualTo(1));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task EveryDocumentOfADuplicatePrimaryKeyIsReturned(bool useLocalCache)
    {
        using var aggregator = NewAggregator();
        if (useLocalCache)
            aggregator.ConfigureLocalCache("persons", 1000);

        // the second time from the local cache, when there is one
        for (var i = 0; i < 2; i++)
        {
            var documents = await aggregator.QueryRawDataByPrimaryKey("persons", 2);
            Assert.That(AsText(documents), Is.EqualTo(new[] { "two", "two again" }));
        }

        if (useLocalCache)
            Assert.That(aggregator.GetStatistics()["persons"].FoundInLocalCache, Is.EqualTo(1));
    }

    [Test]
    public async Task MissingKeyThroughTheLocalCacheReturnsNothing()
    {
        using var aggregator = NewAggregator();
        aggregator.ConfigureLocalCache("persons", 1000);

        Assert.That(await aggregator.QueryRawDataByPrimaryKey("persons", 99), Is.Empty);
        Assert.That(await aggregator.QueryRawDataByPrimaryKey("persons", 99), Is.Empty);
        Assert.That(aggregator.GetStatistics()["persons"].CallsToExternalCache, Is.EqualTo(1),
            "the \"not found\" marker should have been cached");
    }

    [Test]
    public async Task ErrorReportedByTheServerIsNotRetriedAndKeepsTheReplicaConnected()
    {
        using var aggregator = NewAggregator();

        Assert.ThrowsAsync<CacheException>(() => aggregator.QueryRawDataByPrimaryKey("unknown", 1));

        // the replica is still connected, and its connections usable
        Assert.That((await aggregator.GetCollectionsDescription())[0], Is.Not.Null);
        for (var i = 0; i < 4; i++)
            Assert.That(AsText(await aggregator.QueryRawDataByPrimaryKey("persons", 1)), Is.EqualTo(new[] { "one" }));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task QueryFailsWhenNoReplicaIsConnected(bool useLocalCache)
    {
        using var aggregator = NewAggregator();
        if (useLocalCache)
            aggregator.ConfigureLocalCache("persons", 1000);

        Assert.That(await aggregator.QueryRawDataByPrimaryKey("persons", 1), Has.Count.EqualTo(1));

        await _server!.StopAsync(CancellationToken.None);
        _server = null;

        // used to retry forever, until the stack overflowed
        var query = aggregator.QueryRawDataByPrimaryKey("persons", 3);
        Assert.That(await Task.WhenAny(query, Task.Delay(10_000)), Is.SameAs(query), "the query should give up");
        Assert.ThrowsAsync<InvalidOperationException>(() => query);
    }
}
