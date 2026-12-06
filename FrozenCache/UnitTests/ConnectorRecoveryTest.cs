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
/// What happens to pooled connectors when a request fails, or when a pool loses its connection while callers
/// are waiting for one of them.
/// </summary>
public class ConnectorRecoveryTest
{
    private const string StoreName = "teststore_connectorrecovery";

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

        _store = new DataStore(StoreName, IndexType.Dictionary);
        _store.Open();

        var logger = new Mock<ILogger<HostedTcpServer>>();
        var configuration = new Mock<IOptions<ServerSettings>>();
        configuration.Setup(x => x.Value).Returns(new ServerSettings { Port = 0 });

        _server = new HostedTcpServer(_store, logger.Object, configuration.Object);
        _server.StartAsync(CancellationToken.None);

        _store.CreateCollection(new CollectionMetadata("persons", "id"));
        _store.FeedCollection("persons", "v001", [new Item(Encoding.UTF8.GetBytes("one"), 1)]);
    }

    private static async Task<T> WithinSeconds<T>(Task<T> task, int seconds, string what)
    {
        Assert.That(await Task.WhenAny(task, Task.Delay(TimeSpan.FromSeconds(seconds))), Is.SameAs(task),
            $"{what} should not hang");
        return await task;
    }

    private static async Task WithinSeconds(Task task, int seconds, string what)
    {
        Assert.That(await Task.WhenAny(task, Task.Delay(TimeSpan.FromSeconds(seconds))), Is.SameAs(task),
            $"{what} should not hang");
        await task;
    }

    [Test]
    public async Task FailedRequestsDoNotDrainThePool()
    {
        // two connectors: a request that lost its connector on each failure would leave none after two
        using var aggregator = new Aggregator(2, false, true, 10_000, ("localhost", _server!.Port));

        for (var i = 0; i < 5; i++)
        {
            var declare = aggregator.DeclareCollection(" ", "id"); // rejected by the server: no name
            await WithinSeconds(Task.WhenAny(declare), 10, $"failed request {i + 1}");
            Assert.That(declare.IsFaulted, Is.True);
            Assert.That(declare.Exception!.InnerException, Is.InstanceOf<CacheException>());
        }

        Assert.That((await aggregator.GetCollectionsDescription())[0], Is.Not.Null,
            "an error reported by the server should not mark it as down");

        var documents = await WithinSeconds(aggregator.QueryRawDataByPrimaryKey("persons", 1), 10, "a query");
        Assert.That(documents, Has.Count.EqualTo(1));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task CallsAfterDisposeFailInsteadOfRetrying(bool disposeAsync)
    {
        var aggregator = new Aggregator(2, false, true, 10_000, ("localhost", _server!.Port));
        Assert.That(await aggregator.QueryRawDataByPrimaryKey("persons", 1), Has.Count.EqualTo(1));

        if (disposeAsync)
            await aggregator.DisposeAsync();
        else
            aggregator.Dispose();

        // a disposed pool that still looked connected would be chosen again and again, without ever awaiting:
        // on its own task, so that the test fails instead of hanging
        var query = Task.Run(() => aggregator.QueryRawDataByPrimaryKey("persons", 1));
        await WithinSeconds(Task.WhenAny(query), 5, "a query after dispose");
        Assert.That(query.Exception!.InnerException, Is.InstanceOf<InvalidOperationException>());

        Assert.DoesNotThrow(aggregator.Dispose, "disposing twice");
    }

    [Test]
    public async Task WaitingCallerFailsWhenThePoolLosesItsConnection()
    {
        using var pool = new ConnectorPool(1, "localhost", _server!.Port);

        var busy = await pool.Get(); // the only connector
        var waiting = pool.Get();
        Assert.That(waiting.IsCompleted, Is.False);

        pool.MarkAsNotConnected();

        await WithinSeconds(Task.WhenAny(waiting), 5, "a caller waiting for a connector");
        Assert.That(waiting.IsFaulted, Is.True);
        Assert.That(waiting.Exception!.InnerException, Is.InstanceOf<InvalidOperationException>());

        // the busy connector is still healthy, but its pool lost the connection: closed, not pooled again
        pool.Return(busy);
        Assert.That(busy.IsHealthy, Is.False);
        Assert.ThrowsAsync<InvalidOperationException>(() => pool.Get());
    }
}
