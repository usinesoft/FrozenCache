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
/// Declaring a collection through the <see cref="Aggregator"/>: one reachable replica is enough.
/// </summary>
public class DeclareCollectionTest
{
    private const string StoreNamePrefix = "teststore_declarecollection";

    private readonly List<HostedTcpServer> _servers = [];
    private readonly List<DataStore> _stores = [];

    [SetUp]
    public void Setup()
    {
        for (var i = 0; i < 2; i++)
        {
            DataStore.Drop($"{StoreNamePrefix}{i}");

            var store = new DataStore($"{StoreNamePrefix}{i}", IndexType.Dictionary);
            store.Open();
            _stores.Add(store);

            var configuration = new Mock<IOptions<ServerSettings>>();
            configuration.Setup(x => x.Value).Returns(new ServerSettings { Port = 0 });

            var server = new HostedTcpServer(store, new Mock<ILogger<HostedTcpServer>>().Object, configuration.Object);
            server.StartAsync(CancellationToken.None);
            _servers.Add(server);
        }
    }

    [TearDown]
    public void Clean()
    {
        foreach (var server in _servers)
            server.StopAsync(CancellationToken.None).GetAwaiter().GetResult();

        for (var i = 0; i < _stores.Count; i++)
        {
            _stores[i].Dispose();
            DataStore.Drop($"{StoreNamePrefix}{i}");
        }

        _servers.Clear();
        _stores.Clear();
    }

    /// <summary>The watchdog is effectively disabled: a stopped server still looks connected.</summary>
    private Aggregator NewAggregator(int servers) =>
        new(2, false, true, 600_000, _servers.Take(servers).Select(s => ("localhost", s.Port)).ToArray());

    private bool HasCollection(int server, string name) =>
        _stores[server].GetCollectionMetadata(name) != null; // declared, not fed yet

    private static async Task WithinSeconds(Task task, int seconds)
    {
        Assert.That(await Task.WhenAny(task, Task.Delay(TimeSpan.FromSeconds(seconds))), Is.SameAs(task),
            "the declaration should not hang");
    }

    [Test]
    public async Task OneReachableReplicaIsEnough()
    {
        using var aggregator = NewAggregator(2);

        // down, but not yet detected
        await _servers[1].StopAsync(CancellationToken.None);

        var declare = aggregator.DeclareCollection("persons", "id");
        await WithinSeconds(Task.WhenAny(declare), 10);
        Assert.That(declare.IsCompletedSuccessfully, Is.True, () => $"failed with {declare.Exception}");

        Assert.That(HasCollection(0, "persons"), Is.True);

        // known to be down now: skipped from the start
        await aggregator.DeclareCollection("orders", "id");
        Assert.That(HasCollection(0, "orders"), Is.True);
    }

    [Test]
    public async Task FailsWhenNoReplicaCanBeReached()
    {
        using var aggregator = NewAggregator(1);

        await _servers[0].StopAsync(CancellationToken.None);

        // still looks connected: the connection failure itself
        var declare = aggregator.DeclareCollection("persons", "id");
        await WithinSeconds(Task.WhenAny(declare), 10);
        Assert.That(declare.IsFaulted, Is.True, "no replica declared the collection");

        // now known to be down
        Assert.ThrowsAsync<CacheException>(() => aggregator.DeclareCollection("persons", "id"));
    }

    [Test]
    public async Task ErrorReportedByAServerIsThrown()
    {
        using var aggregator = NewAggregator(2);
        await aggregator.DeclareCollection("persons", "id");

        // already declared with another primary key
        Assert.ThrowsAsync<CacheException>(() => aggregator.DeclareCollection("persons", "name"));

        // the same declaration again changes nothing
        await aggregator.DeclareCollection("persons", "id");
        Assert.That(HasCollection(0, "persons") && HasCollection(1, "persons"), Is.True);
    }
}
