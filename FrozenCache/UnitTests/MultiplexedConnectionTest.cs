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
/// Multiplexed connections (<see cref="Multiplexing"/>, <see cref="MultiplexedConnector"/>), and the answers the
/// server writes straight from the store, on both kinds of connection.
/// </summary>
public class MultiplexedConnectionTest
{
    private const string StoreName = "teststore_multiplexed";

    /// <summary>Longer than 31 bytes: a str8 name, not a fixstr.</summary>
    private const string LongName = "a_collection_with_a_rather_long_name";

    private HostedTcpServer? _server;
    private DataStore _store = null!;

    private static readonly byte[] Large = Enumerable.Range(0, 70_000).Select(i => (byte)i).ToArray(); // bin32
    private static readonly byte[] Medium = Enumerable.Range(0, 300).Select(i => (byte)(i * 7)).ToArray(); // bin16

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
        _store.FeedCollection("persons", "v001",
        [
            new Item(Encoding.UTF8.GetBytes("one"), 1),
            new Item(Medium, 2),
            new Item(Encoding.UTF8.GetBytes("two again"), 2), // duplicate primary key
            new Item(Large, 3)
        ]);

        _store.CreateCollection(new CollectionMetadata(LongName, "id"));
        _store.FeedCollection(LongName, "v001",
            Enumerable.Range(0, 1000).Select(i => new Item(Encoding.UTF8.GetBytes($"item {i}"), i)).ToList());

        // orders by customer: customer i % 10, one of them with the large document too
        _store.CreateCollection(new CollectionMetadata("orders", "id", "customer"));
        _store.FeedCollection("orders", "v001",
            Enumerable.Range(0, 200).Select(i => new Item(Encoding.UTF8.GetBytes($"order {i}"), i, i % 10))
                .Append(new Item(Large, 1000, 3)).ToList());
    }

    private static async Task<List<byte[]>> StreamClassic(Connector classic, string collection, string index, long key)
    {
        var documents = new List<byte[]>();
        await foreach (var (_, data) in classic.StreamBySecondaryIndex(collection, index, key))
            documents.Add(data);
        return documents;
    }

    [TestCase(0L, 20)]
    [TestCase(3L, 21)]
    [TestCase(42L, 0)]
    public async Task ClassicAndMultiplexedSecondaryIndexAnswersAreTheSame(long customer, int count)
    {
        using var classic = NewClassic();
        using var multiplexed = NewMultiplexed();

        var expected = await StreamClassic(classic, "orders", "customer", customer);
        var actual = await multiplexed.QueryBySecondaryIndex("orders", "customer", customer);

        Assert.That(expected, Has.Count.EqualTo(count));
        Assert.That(Sorted(actual), Is.EqualTo(Sorted(expected)));

        // the primary key is an index too
        var byId = await multiplexed.QueryBySecondaryIndex("orders", "id", 7);
        Assert.That(byId.Select(d => Encoding.UTF8.GetString(d)), Is.EqualTo(new[] { "order 7" }));
    }

    [TestCase("unknown", "customer")]
    [TestCase("orders", "unknown")]
    public async Task ASecondaryIndexErrorLeavesTheConnectionUsable(string collection, string index)
    {
        using var multiplexed = NewMultiplexed();

        var error = Assert.ThrowsAsync<CacheException>(() => multiplexed.QueryBySecondaryIndex(collection, index, 1));
        Assert.That(error, Is.Not.InstanceOf<ConnectionClosedException>());

        Assert.That(multiplexed.SecondaryQueriesNotServed, Is.False);
        Assert.That(await multiplexed.QueryBySecondaryIndex("orders", "customer", 1), Has.Count.EqualTo(20));
    }

    [Test]
    [CancelAfter(60_000)]
    public async Task AnAnswerOverTheMultiplexedLimitIsStreamedByTheAggregator(CancellationToken token)
    {
        // 1000 documents of 70 KB with one key: 70 MB, over the 64 MiB of one multiplexed answer
        _store.CreateCollection(new CollectionMetadata("big", "id", "group"));
        _store.FeedCollection("big", "v001", Enumerable.Range(0, 1000).Select(i => new Item(Large, i, 1)).ToList());

        using var multiplexed = NewMultiplexed();
        var error = Assert.ThrowsAsync<CacheException>(() => multiplexed.QueryBySecondaryIndex("big", "group", 1));
        Assert.That(error!.Message, Does.Contain("larger than"));
        Assert.That(await multiplexed.Ping(), Is.True);

        using var aggregator = new Aggregator(2, false, true, 10_000, ("localhost", _server!.Port));
        aggregator.RegisterTypedCollection<byte[]>("big", b => b, b => b, _ => 0, _ => 1);
        var documents = await aggregator.QueryBySecondaryKey<byte[]>("big", "group", 1).WaitAsync(token);

        Assert.That(documents, Has.Count.EqualTo(1000));
        Assert.That(documents.All(d => d.SequenceEqual(Large)), Is.True);
    }

    [TestCase(0)]
    [TestCase(4)]
    public async Task TheAggregatorQueriesBySecondaryKeyWithOrWithoutMultiplexing(int multiplexedConnections)
    {
        using var aggregator = new Aggregator(2, false, true, 10_000, ("localhost", _server!.Port));
        aggregator.MultiplexedConnections = multiplexedConnections;
        aggregator.RegisterTypedCollection<string>("orders", Encoding.UTF8.GetBytes, Encoding.UTF8.GetString,
            _ => 0, _ => 0);

        var results = await Task.WhenAll(Enumerable.Range(0, 100)
            .Select(i => aggregator.QueryBySecondaryKey<string>("orders", "customer", i % 10)));

        for (var i = 0; i < results.Length; i++)
        {
            var orders = results[i].Where(o => o.StartsWith("order ", StringComparison.Ordinal)).ToList();
            Assert.That(orders, Has.Count.EqualTo(20));
            Assert.That(orders.All(o => int.Parse(o[6..]) % 10 == i % 10), Is.True);
        }

        Assert.ThrowsAsync<CacheException>(() => aggregator.QueryBySecondaryKey<string>("orders", "unknown", 1));
    }

    private MultiplexedConnector NewMultiplexed()
    {
        var connector = new MultiplexedConnector("localhost", _server!.Port);
        Assert.That(connector.Connect(), Is.True, connector.LastError);
        return connector;
    }

    private Connector NewClassic()
    {
        var connector = new Connector("localhost", _server!.Port);
        Assert.That(connector.Connect(), Is.True, connector.LastError);
        return connector;
    }

    private static byte[][] Sorted(List<byte[]> documents) =>
        documents.OrderBy(d => d.Length).ThenBy(Convert.ToBase64String).ToArray();

    [TestCase("persons", new long[] { 1 })]
    [TestCase("persons", new long[] { 2 })]
    [TestCase("persons", new long[] { 3 })]
    [TestCase("persons", new long[] { 1, 2, 3, 99 })]
    [TestCase("persons", new long[] { 99 })]
    [TestCase(LongName, new long[] { 0, 500, 999 })]
    public async Task ClassicAndMultiplexedAnswersAreTheSame(string collection, long[] keys)
    {
        using var classic = NewClassic();
        using var multiplexed = NewMultiplexed();

        // the classic client reads the answer with the MessagePack serializer: this checks the hand-written bytes
        var expected = await classic.QueryByPrimaryKey(collection, keys);
        var actual = await multiplexed.QueryByPrimaryKey(collection, keys);

        var count = keys.Sum(k => collection == LongName ? 1 : k switch { 1 or 3 => 1, 2 => 2, _ => 0 });
        Assert.That(expected, Has.Count.EqualTo(count));
        Assert.That(Sorted(actual), Is.EqualTo(Sorted(expected)));
        if (keys.Contains(3) && collection == "persons")
            Assert.That(actual.Any(d => d.SequenceEqual(Large)), Is.True);
    }

    [Test]
    [CancelAfter(30_000)]
    public async Task ManyConcurrentQueriesOnOneConnectionGetTheirOwnAnswers(CancellationToken token)
    {
        using var multiplexed = NewMultiplexed();

        var queries = Enumerable.Range(0, 5000).Select(async i =>
        {
            await Task.Yield();
            var key = i % 1000;
            var documents = await multiplexed.QueryByPrimaryKey(LongName, key);
            return (key, documents);
        }).ToArray();

        var results = await Task.WhenAll(queries).WaitAsync(token);

        foreach (var (key, documents) in results)
        {
            Assert.That(documents, Has.Count.EqualTo(1));
            Assert.That(Encoding.UTF8.GetString(documents[0]), Is.EqualTo($"item {key}"));
        }

        Assert.That(multiplexed.InFlight, Is.Zero);
    }

    [Test]
    public async Task AnErrorReportedByTheServerLeavesTheConnectionUsable()
    {
        using var multiplexed = NewMultiplexed();

        var error = Assert.ThrowsAsync<CacheException>(() => multiplexed.QueryByPrimaryKey("unknown", 1));
        Assert.That(error, Is.Not.InstanceOf<ConnectionClosedException>());
        Assert.That(error!.Message, Does.StartWith("Query failed:"));

        Assert.That(multiplexed.IsHealthy, Is.True);
        Assert.That(await multiplexed.Ping(), Is.True);
        Assert.That(await multiplexed.QueryByPrimaryKey("persons", 1), Has.Count.EqualTo(1));
    }

    [Test]
    public async Task AnAnswerOverTheClassicLimitFailsOnlyOnAClassicConnection()
    {
        // 20 times the 70 KB document: 1.4 MB, over the classic readers' 1 MiB
        var keys = Enumerable.Repeat(3L, 20).ToArray();

        using var classic = NewClassic();
        var error = Assert.ThrowsAsync<CacheException>(() => classic.QueryByPrimaryKey("persons", keys));
        Assert.That(error!.Message, Does.Contain("larger than"));

        // the classic connection is still in step after the error
        Assert.That(await classic.QueryByPrimaryKey("persons", 1), Has.Count.EqualTo(1));

        using var multiplexed = NewMultiplexed();
        var documents = await multiplexed.QueryByPrimaryKey("persons", keys);
        Assert.That(documents, Has.Count.EqualTo(20));
        Assert.That(documents.All(d => d.SequenceEqual(Large)), Is.True);
    }

    [Test]
    public async Task ConnectionLossFailsTheRequestsInFlight()
    {
        var multiplexed = NewMultiplexed();
        Assert.That(await multiplexed.Ping(), Is.True);

        multiplexed.Dispose();

        Assert.That(multiplexed.IsHealthy, Is.False);
        Assert.ThrowsAsync<ConnectionClosedException>(() => multiplexed.QueryByPrimaryKey("persons", 1));
    }

    [Test]
    [CancelAfter(10_000)]
    public async Task AServerWithoutMultiplexingIsDetected(CancellationToken token)
    {
        // an older server: it does not know the message type, and closes the connection
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;

        var server = Task.Run(async () =>
        {
            using var client = await listener.AcceptTcpClientAsync(token);
            var header = new byte[8];
            await client.GetStream().ReadExactlyAsync(header, token);
        }, token);

        using var connector = new MultiplexedConnector("127.0.0.1", port);
        Assert.That(connector.Connect(), Is.False);
        Assert.That(connector.NotSupported, Is.True);
        Assert.That(connector.LastError, Does.Contain("does not support"));

        await server;
    }

    [TestCase(0)]
    [TestCase(4)]
    public async Task TheAggregatorAnswersWithOrWithoutMultiplexing(int multiplexedConnections)
    {
        using var aggregator = new Aggregator(2, false, true, 10_000, ("localhost", _server!.Port));
        aggregator.MultiplexedConnections = multiplexedConnections;

        var results = await Task.WhenAll(Enumerable.Range(0, 200)
            .Select(i => aggregator.QueryRawDataByPrimaryKey(LongName, i, i + 1)));

        for (var i = 0; i < results.Length; i++)
            Assert.That(results[i].Select(d => Encoding.UTF8.GetString(d)).Order(),
                Is.EqualTo(new[] { $"item {i}", $"item {i + 1}" }.Order()));

        Assert.That(aggregator.MultiplexedConnections, Is.EqualTo(multiplexedConnections));
    }

    [Test]
    [CancelAfter(10_000)]
    public async Task TheServerWritesTheDocumentsCountOn32Bits(CancellationToken token)
    {
        using var client = new TcpClient();
        await client.ConnectAsync(IPAddress.Loopback, _server!.Port, token);
        var stream = client.GetStream();

        await stream.WriteMessageAsync(new QueryByPrimaryKey("persons", 1), token);

        var answer = new byte[28];
        await stream.ReadExactlyAsync(answer, token);

        // reference vector, also decoded by the Rust client's protocol tests: header, then [true, documents
        // (array 32), "persons"]
        Assert.That(Convert.ToHexString(answer),
            Is.EqualTo("080000001400000093C3DD00000001C4036F6E65A7706572736F6E73"));
    }

    [Test]
    public void TheHeaderRoundTrips()
    {
        var header = new byte[Multiplexing.HeaderSize];
        Multiplexing.WriteHeader(header, MessageType.QueryResponse, 1234, 0xDEADBEEF);

        // reference vector, also checked by the Rust client's protocol tests
        Assert.That(Convert.ToHexString(header), Is.EqualTo("08000040D2040000EFBEADDE"));

        Assert.That(Multiplexing.TryReadHeader(header, out var type, out var size, out var id), Is.True);
        using (Assert.EnterMultipleScope())
        {
            Assert.That(type, Is.EqualTo(MessageType.QueryResponse));
            Assert.That(size, Is.EqualTo(1234));
            Assert.That(id, Is.EqualTo(0xDEADBEEF));
        }

        // a classic header is not a multiplexed one
        Assert.That(Multiplexing.TryReadHeader([8, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0], out _, out _, out _), Is.False);
    }
}
