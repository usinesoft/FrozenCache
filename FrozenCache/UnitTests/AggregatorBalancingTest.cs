using System.Net;
using System.Net.Sockets;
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
/// How the <see cref="Aggregator"/> spreads queries by key over the replicas (a lone caller stays on one, concurrent
/// callers spread), and inline completions on multiplexed connections.
/// </summary>
public class AggregatorBalancingTest
{
    private const string StoreName = "teststore_balancing";

    private readonly List<HostedTcpServer> _servers = [];
    private DataStore _store = null!;

    [SetUp]
    public void Setup()
    {
        DataStore.Drop(StoreName);

        _store = new DataStore(StoreName, IndexType.Dictionary);
        _store.Open();

        _store.CreateCollection(new CollectionMetadata("items", "id", "group"));
        _store.FeedCollection("items", "v001",
            Enumerable.Range(0, 1000).Select(i => new Item(Encoding.UTF8.GetBytes($"item {i}"), i, i % 10)).ToList());

        // two replicas serving the same store
        for (var i = 0; i < 2; i++)
        {
            var logger = new Mock<ILogger<HostedTcpServer>>();
            var configuration = new Mock<IOptions<ServerSettings>>();
            configuration.Setup(x => x.Value).Returns(new ServerSettings { Port = 0 });

            var server = new HostedTcpServer(_store, logger.Object, configuration.Object);
            server.StartAsync(CancellationToken.None);
            _servers.Add(server);
        }
    }

    [TearDown]
    public void Clean()
    {
        foreach (var server in _servers)
            server.StopAsync(CancellationToken.None).GetAwaiter().GetResult();
        _servers.Clear();
        _store.Dispose();
        DataStore.Drop(StoreName);
    }

    private Aggregator NewAggregator(bool inline = false, int multiplexed = 4)
    {
        var aggregator = new Aggregator(2, false, true, 10_000,
            _servers.Select(s => ("localhost", s.Port)).ToArray());
        aggregator.MultiplexedConnections = multiplexed;
        aggregator.InlineCompletions = inline;
        aggregator.RegisterTypedCollection<string>("items", Encoding.UTF8.GetBytes, Encoding.UTF8.GetString,
            _ => 0, _ => 0);
        return aggregator;
    }

    private static long[] Requests(Aggregator aggregator) =>
        aggregator.GetPoolsWithLastVersion("items").Select(p => p.Requests).ToArray();

    [TestCase(false, 4)]
    [TestCase(true, 4)]
    [TestCase(false, 0)]
    public async Task ALoneCallerStaysOnOneReplica(bool inline, int multiplexed)
    {
        using var aggregator = NewAggregator(inline, multiplexed);
        Assert.That(aggregator.GetPoolsWithLastVersion("items"), Has.Count.EqualTo(2));

        for (var i = 0; i < 100; i++)
        {
            var documents = await aggregator.QueryRawDataByPrimaryKey("items", i);
            Assert.That(Encoding.UTF8.GetString(documents.Single()), Is.EqualTo($"item {i}"));

            var group = await aggregator.QueryBySecondaryKey<string>("items", "group", i % 10);
            Assert.That(group, Has.Count.EqualTo(100));
        }

        // without multiplexing, queries by secondary key are streams: round robin, not counted
        var counted = multiplexed > 0 ? 200 : 100;
        Assert.That(Requests(aggregator).Order(), Is.EqualTo(new long[] { 0, counted }));
    }

    [TestCase(false)]
    [TestCase(true)]
    [CancelAfter(30_000)]
    public async Task ConcurrentCallersSpreadOverTheReplicas(bool inline, CancellationToken token)
    {
        using var aggregator = NewAggregator(inline);

        var callers = Enumerable.Range(0, 32).Select(async c =>
        {
            await Task.Yield();
            for (var i = 0; i < 100; i++)
            {
                var key = (c * 100 + i) % 1000;
                var documents = await aggregator.QueryRawDataByPrimaryKey("items", key);
                Assert.That(Encoding.UTF8.GetString(documents.Single()), Is.EqualTo($"item {key}"));
            }
        });
        await Task.WhenAll(callers).WaitAsync(token);

        var requests = Requests(aggregator);
        Assert.That(requests.Sum(), Is.EqualTo(3200));
        // each replica takes a real share (even spread: 1600 each)
        Assert.That(requests.Min(), Is.GreaterThan(3200 / 5), string.Join(", ", requests));
        Assert.That(aggregator.GetPoolsWithLastVersion("items").Sum(p => p.InFlight), Is.Zero);
    }

    [Test]
    [CancelAfter(30_000)]
    public async Task InlineCompletionsAnswerEveryRequest(CancellationToken token)
    {
        using var multiplexed = new MultiplexedConnector("localhost", _servers[0].Port, inlineCompletions: true);
        Assert.That(multiplexed.Connect(), Is.True, multiplexed.LastError);

        var queries = Enumerable.Range(0, 5000).Select(async i =>
        {
            await Task.Yield();
            var key = i % 1000;
            // several in a row: the next request goes out from the read loop
            var first = await multiplexed.QueryByPrimaryKey("items", key);
            var second = await multiplexed.QueryByPrimaryKey("items", (key + 1) % 1000);
            return (key, first, second);
        }).ToArray();

        foreach (var (key, first, second) in await Task.WhenAll(queries).WaitAsync(token))
        {
            Assert.That(Encoding.UTF8.GetString(first.Single()), Is.EqualTo($"item {key}"));
            Assert.That(Encoding.UTF8.GetString(second.Single()), Is.EqualTo($"item {(key + 1) % 1000}"));
        }

        var error = Assert.ThrowsAsync<CacheException>(() => multiplexed.QueryByPrimaryKey("unknown", 1));
        Assert.That(error, Is.Not.InstanceOf<ConnectionClosedException>());
        Assert.That(await multiplexed.Ping(), Is.True);
        Assert.That(multiplexed.InFlight, Is.Zero);
    }

    [Test]
    [CancelAfter(10_000)]
    public async Task AFailureNeverResumesCallersOnTheDisposingThread(CancellationToken token)
    {
        // a server that accepts multiplexing and then never answers
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(token);
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        var server = Task.Run(async () =>
        {
            using var client = await listener.AcceptTcpClientAsync(stop.Token);
            var stream = client.GetStream();
            await stream.ReadExactlyAsync(new byte[8], stop.Token);
            var answer = new byte[8];
            BitConverter.TryWriteBytes(answer, (int)MessageType.Multiplex);
            await stream.WriteAsync(answer, stop.Token);
            await Task.Delay(Timeout.Infinite, stop.Token).ContinueWith(_ => { }, TaskScheduler.Default);
        }, stop.Token);

        var multiplexed = new MultiplexedConnector("127.0.0.1", port, inlineCompletions: true);
        Assert.That(multiplexed.Connect(), Is.True, multiplexed.LastError);

        var query = multiplexed.QueryByPrimaryKey("items", 1);
        var resumedOn = query.ContinueWith(_ => Environment.CurrentManagedThreadId,
            CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);

        multiplexed.Dispose();
        var disposedOn = Environment.CurrentManagedThreadId;

        Assert.ThrowsAsync<ConnectionClosedException>(() => query);
        Assert.That(await resumedOn.WaitAsync(token), Is.Not.EqualTo(disposedOn));

        await stop.CancelAsync();
        await server;
    }
}
