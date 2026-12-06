using System.Diagnostics;
using CacheClient;
using CacheClient.LocalCache;
using Messages;

#pragma warning disable S112

namespace PerfTest
{
    internal class Program
    {
        private const string DefaultServer = "localhost:5123";
        private const string DefaultCollection = "big";
        private const int DefaultSize = 2_000_000;
        private const int DefaultQueries = 200;

        /// <summary>
        /// Secondary index of the collections fed by this tool. Historical name, kept so that existing collections
        /// remain compatible: it holds the item's group (id % <see cref="SecondaryKeyGroups"/>), so that each value
        /// matches many items.
        /// </summary>
        private const string SecondaryIndex = "name";
        private const int SecondaryKeyGroups = 1000;

        /// <summary>
        /// Concurrent queries in the parallel secondary-key run, and connection pool size.
        /// </summary>
        private const int Concurrency = 8;

        /// <summary>
        /// Duration of each measured run of the parallel read (--threads), preceded by a warm-up of
        /// <see cref="ParallelWarmUpSeconds"/>.
        /// </summary>
        private const int ParallelRunSeconds = 5;
        private const int ParallelWarmUpSeconds = 1;

        /// <summary>
        /// Keys per call in the parallel read.
        /// </summary>
        private static readonly int[] ParallelBatchSizes = [1, 10, 100];

        /// <summary>
        /// Default capacity of the local cache (--localCache), as a fraction of the collection: with random keys,
        /// most lookups miss and go to the server.
        /// </summary>
        private const int DefaultLocalCacheDivisor = 10;

        /// <summary>
        /// The command line, once parsed.
        /// </summary>
        /// <param name="Threads">Concurrent callers of the parallel read; null: the plain read.</param>
        /// <param name="CacheCapacity">Null: no local cache; 0: the default capacity, sized on the collection.</param>
        private sealed record RunOptions(string Action, string Collection, int Size, int Queries, int? Threads,
            int? CacheCapacity, bool UseSsl);

        private static readonly string Usage = $"""
            Usage: PerfTest [feed|read|stream|secondary|help] [options]

              feed       create the collection (if needed) and feed a new version named after the current time (UTC, yyyyMMdd_HHmmss)
              read       query random primary keys in batches of 1, 5, 10 and 100 (default action); with --threads,
                         from concurrent callers, and with --localCache, through the local cache
              stream     stream the whole collection (from one replica with --servers)
              secondary  query random secondary key values through the Aggregator, sequentially then {Concurrency} at a time;
                         each value matches about size/{SecondaryKeyGroups} items
              help       print this help (also --help, -h, -?)

            Options:
              --server <host:port>          server to connect to (default {DefaultServer})
              --servers <host:port+...>     a cluster of replicas, used through the Aggregator: feeds go to every
                                            replica, queries and streams are spread across them (instead of --server)
              --collection <name>           collection name (default {DefaultCollection})
              --size <count>                number of items to feed; feed only (default {DefaultSize})
              --queries <count>             number of queries per run; secondary only (default {DefaultQueries})
              --threads <count>             read only: query from this many concurrent callers through the Aggregator,
                                            for {ParallelRunSeconds} s per batch size ({string.Join(", ", ParallelBatchSizes)} keys per call), after a
                                            baseline with 1 caller; each pool gets at least one connection per caller
              --localCache [capacity]       read only: query through the Aggregator's local cache of this many items
                                            (default 1/{DefaultLocalCacheDivisor} of the collection, so that most lookups miss);
                                            with --threads, or else with a single caller
              --ssl                         connect over TLS (server certificate is not validated)
            """;

        static async Task<int> Main(string[] args)
        {
            string action = "read";
            string? server = null;
            string? servers = null;
            string collection = DefaultCollection;
            int size = DefaultSize;
            int queries = DefaultQueries;
            int? threads = null;
            bool localCache = false;
            int? localCacheCapacity = null;
            bool useSsl = false;

            if (args.Any(a => a.ToLowerInvariant() is "help" or "--help" or "-h" or "-?" or "/?"))
            {
                Console.WriteLine(Usage);
                return 0;
            }

            // the position of the next argument: an option taking a value consumes it with NextValue/NextPositive
            var next = 0;

            string? NextValue() => next < args.Length ? args[next++] : null;

            int? NextPositive()
            {
                if (next < args.Length && int.TryParse(args[next], out var value) && value > 0)
                {
                    next++;
                    return value;
                }
                return null;
            }

            while (next < args.Length)
            {
                string arg = args[next++];

                if (!arg.StartsWith("--"))
                {
                    action = arg.ToLowerInvariant();
                    continue;
                }

                bool valid = true;

                switch (arg.ToLowerInvariant())
                {
                    case "--ssl":
                        useSsl = true;
                        break;
                    case "--server":
                        server = NextValue();
                        valid = server != null;
                        break;
                    case "--servers":
                        servers = NextValue();
                        valid = servers != null;
                        break;
                    case "--collection":
                        var name = NextValue();
                        valid = name != null;
                        collection = name ?? collection;
                        break;
                    case "--size":
                        var parsedSize = NextPositive();
                        valid = parsedSize != null;
                        size = parsedSize ?? size;
                        break;
                    case "--queries":
                        var parsedQueries = NextPositive();
                        valid = parsedQueries != null;
                        queries = parsedQueries ?? queries;
                        break;
                    case "--threads":
                        threads = NextPositive();
                        valid = threads != null;
                        break;
                    case "--localcache":
                        // the capacity is optional: only a number following the option is taken as one
                        localCache = true;
                        if (next < args.Length && int.TryParse(args[next], out _))
                        {
                            localCacheCapacity = NextPositive();
                            valid = localCacheCapacity != null;
                        }
                        break;
                    default:
                        valid = false;
                        break;
                }

                if (!valid)
                {
                    Console.WriteLine($"Invalid or incomplete option: {arg}");
                    Console.WriteLine(Usage);
                    return 1;
                }
            }

            if (action is not ("feed" or "read" or "stream" or "secondary"))
            {
                Console.WriteLine($"Unknown action: {action}");
                Console.WriteLine(Usage);
                return 1;
            }

            if ((threads != null || localCache) && action != "read")
            {
                Console.WriteLine("--threads and --localCache apply only to the read action");
                return 1;
            }

            // the local cache lives in the Aggregator, which the parallel read goes through
            if (localCache)
                threads ??= 1;

            var cacheCapacity = localCache ? localCacheCapacity ?? 0 : (int?)null; // 0: default, sized on the collection

            if (server != null && servers != null)
            {
                Console.WriteLine("Use either --server or --servers, not both");
                return 1;
            }

            if (servers != null)
            {
                if (!TryParseServers(servers, out var cluster))
                {
                    Console.WriteLine($"Invalid servers '{servers}', expected host1:port1+host2:port2+...");
                    return 1;
                }

                Console.WriteLine($"Action:{action}, Servers:{string.Join("+", cluster.Select(Address))}, " +
                                  $"Collection:{collection}, Ssl:{useSsl}");

                return await RunOnCluster(
                    new RunOptions(action, collection, size, queries, threads, cacheCapacity, useSsl), cluster);
            }

            server ??= DefaultServer;

            if (!TryParseServer(server, out var host, out var port))
            {
                Console.WriteLine($"Invalid server '{server}', expected host:port");
                return 1;
            }

            Console.WriteLine($"Action:{action}, Server:{host}:{port}, Collection:{collection}, Ssl:{useSsl}");

            // certificate validation is skipped: this tool is meant to run against a local/dev server,
            // typically using a self-signed certificate
            var connector = new Connector(host, port, useSsl: useSsl, validateServerCertificate: false);

            if (!connector.Connect())
            {
                Console.WriteLine($"Failed to connect to server: {connector.LastError}");
                return 1;
            }

            Console.WriteLine("Connected to server");

            try
            {
                if (action == "feed")
                {
                    await FeedData(connector, collection, size);
                }
                else if (action == "stream")
                {
                    await StreamData(connector.StreamAllData(collection));
                }
                else
                {
                    var info = await GetNonEmptyCollection(connector, collection);
                    if (info == null)
                        return 0;

                    if (action == "secondary")
                        await QueryBySecondaryKey([(host, port)], useSsl, collection, info, queries);
                    else if (threads != null)
                    {
                        // a Connector serves one call at a time: concurrent callers go through the Aggregator
                        using var aggregator = new Aggregator(Math.Max(Concurrency, threads.Value), useSsl, false, 10_000,
                            (host, port));
                        await ReadThroughAggregator(aggregator, collection, info, threads.Value, cacheCapacity);
                    }
                    else
                        await ReadData(ids => connector.QueryByPrimaryKey(collection, ids), info.Count);
                }
            }
            catch (CacheException e)
            {
                // protocol-level failures (e.g. an SSL mismatch) are expected operator errors, not crashes
                Console.WriteLine(e.Message);
                return 1;
            }

            return 0;
        }

        // accepts "host:port", or "host" alone (default port); the last ':' separates the port so that
        // bracketed IPv6 literals like [::1]:5123 also work
        private static bool TryParseServer(string server, out string host, out int port)
        {
            port = 5123;
            host = server;

            int separator = server.LastIndexOf(':');
            if (separator > 0 && server.IndexOf(']', separator) < 0)
            {
                host = server[..separator];
                if (!int.TryParse(server[(separator + 1)..], out port) || port is <= 0 or > 65535)
                    return false;
            }

            host = host.Trim('[', ']');
            return host.Length > 0;
        }

        /// <summary>
        /// "host1:port1+host2:port2+...", each part as accepted by <see cref="TryParseServer"/>; at least one, no
        /// duplicates.
        /// </summary>
        private static bool TryParseServers(string servers, out (string Host, int Port)[] cluster)
        {
            var parsed = new List<(string Host, int Port)>();

            foreach (var part in servers.Split('+', StringSplitOptions.TrimEntries))
            {
                if (!TryParseServer(part, out var host, out var port))
                {
                    cluster = [];
                    return false;
                }
                parsed.Add((host, port));
            }

            cluster = parsed.ToArray();
            return cluster.Length > 0 &&
                   cluster.Distinct().Count() == cluster.Length;
        }

        private static string Address((string Host, int Port) server) => $"{server.Host}:{server.Port}";

        /// <summary>
        /// The same actions on a cluster of replicas, through the Aggregator.
        /// </summary>
        private static async Task<int> RunOnCluster(RunOptions options, (string Host, int Port)[] cluster)
        {
            var (action, collection, size, queries, threads, cacheCapacity, useSsl) = options;

            try
            {
                // certificate validation is skipped, as for a single server; with --threads, at least one
                // connection per concurrent caller, so that callers never wait for a free connection
                using var aggregator = new Aggregator(Math.Max(Concurrency, threads ?? 1), useSsl, false, 10_000, cluster);

                if (action == "feed")
                    return await FeedCluster(aggregator, cluster, collection, size) ? 0 : 1;

                var info = await DescribeCluster(aggregator, cluster, collection);
                if (info == null)
                    return 1;

                if (action == "stream")
                    await StreamData(aggregator.StreamAllData(collection)); // from one replica, like any client
                else if (action == "secondary")
                    await QueryBySecondaryKey(cluster, useSsl, collection, info, queries);
                else if (threads != null)
                    await ReadThroughAggregator(aggregator, collection, info, threads.Value, cacheCapacity);
                else
                    await ReadData(ids => aggregator.QueryRawDataByPrimaryKey(collection, ids), info.Count);

                return 0;
            }
            catch (Exception e) when (e is CacheException or InvalidOperationException)
            {
                Console.WriteLine(e.Message);
                return 1;
            }
        }

        /// <summary>
        /// Prints what every replica reports for the collection, and returns the description to test against:
        /// null (with a message) if no replica is connected, or the collection is missing or empty.
        /// </summary>
        private static async Task<CollectionInformation?> DescribeCluster(Aggregator aggregator,
            (string Host, int Port)[] cluster, string collection)
        {
            // one description per replica, in the order of the servers; null for a replica that isn't connected
            var descriptions = await aggregator.GetCollectionsDescription();

            CollectionInformation? reference = null;
            var connected = 0;
            var inSync = true;

            for (var i = 0; i < cluster.Length; i++)
            {
                var name = Address(cluster[i]);
                var description = descriptions[i];
                if (description == null)
                {
                    Console.WriteLine($"  {name}: not connected");
                    continue;
                }

                connected++;
                var info = description.Collections.FirstOrDefault(c => c.Name == collection);
                if (info == null)
                {
                    Console.WriteLine($"  {name}: no collection '{collection}'");
                    inSync = false;
                    continue;
                }

                Console.WriteLine($"  {name}: version {info.LastVersion}, {info.Count:N0} items");

                if (reference == null)
                    reference = info;
                else if (info.LastVersion != reference.LastVersion || info.Count != reference.Count)
                    inSync = false;
            }

            if (connected == 0)
            {
                Console.WriteLine("Failed to connect to any server");
                return null;
            }

            if (connected < cluster.Length)
                Console.WriteLine($"Warning: {cluster.Length - connected} of {cluster.Length} servers are not connected");

            if (!inSync)
                Console.WriteLine("Warning: the replicas don't have the same version of the collection");

            if (reference == null || reference.Count == 0)
            {
                Console.WriteLine($"Collection '{collection}' not found or empty");
                return null;
            }

            return reference;
        }

        /// <summary>
        /// Feeds every connected replica in parallel through the Aggregator, which names the version (UTC,
        /// yyyyMMdd_HHmmss). False if no replica is connected.
        /// </summary>
        private static async Task<bool> FeedCluster(Aggregator aggregator, (string Host, int Port)[] cluster,
            string collection, int count)
        {
            var connected = (await aggregator.GetCollectionsDescription()).Count(d => d != null);
            if (connected == 0)
            {
                Console.WriteLine("Failed to connect to any server");
                return false;
            }

            await aggregator.DeclareCollection(collection, "id", SecondaryIndex);

            // the Aggregator feeds typed objects: Item itself, serialized as its raw data, keyed by its own keys
            aggregator.RegisterTypedCollection<Item>(collection,
                item => item.Data,
                data => new Item(data),
                item => item.Keys[0],
                item => item.Keys[1]);

            Console.WriteLine($"Feeding {count} items into '{collection}' on {connected} of {cluster.Length} servers");

            var watch = Stopwatch.StartNew();
            await aggregator.FeedCollection(collection, GetItems(count, 100, 500));
            watch.Stop();
            Console.WriteLine($"Feeding {count} items items took {watch.ElapsedMilliseconds} ms");

            await DescribeCluster(aggregator, cluster, collection);
            return true;
        }

        /// <summary>
        /// The collection's description, or null (with a message) if it doesn't exist or is empty.
        /// </summary>
        private static async Task<CollectionInformation?> GetNonEmptyCollection(Connector connector, string collection)
        {
            var description = await connector.GetCollectionsDescription();
            var info = description.Collections.FirstOrDefault(c => c.Name == collection);
            if (info == null || info.Count == 0)
            {
                Console.WriteLine($"Collection '{collection}' not found or empty");
                return null;
            }

            Console.WriteLine($"Collection '{collection}' version {info.LastVersion} contains {info.Count} items");
            return info;
        }

        /// <param name="query">A query by primary keys: through a Connector, or through the Aggregator.</param>
        /// <param name="maxId">Items are fed with primary keys 0..count-1, so the collection size gives the key range.</param>
        private static async Task ReadData(Func<long[], Task<List<byte[]>>> query, int maxId)
        {
            await QueryByBatch(query, 1, 100, maxId);
            var watch = Stopwatch.StartNew();
            await QueryByBatch(query, 1, 100, maxId);
            watch.Stop();
            Console.WriteLine($"Reading 100 objects one by one took {watch.ElapsedMilliseconds} ms");

            await QueryByBatch(query, 5, 100, maxId);
            watch = Stopwatch.StartNew();
            await QueryByBatch(query, 5, 100, maxId);
            watch.Stop();
            Console.WriteLine($"Reading 100 times 5 objects took {watch.ElapsedMilliseconds} ms");

            await QueryByBatch(query, 10, 100, maxId);
            watch = Stopwatch.StartNew();
            await QueryByBatch(query, 10, 100, maxId);
            watch.Stop();
            Console.WriteLine($"Reading 100 times 10 objects took {watch.ElapsedMilliseconds} ms");

            await QueryByBatch(query, 100, 100, maxId);
            watch = Stopwatch.StartNew();
            await QueryByBatch(query, 100, 100, maxId);
            watch.Stop();
            Console.WriteLine($"Reading 100 times 100 objects took {watch.ElapsedMilliseconds} ms");
        }

        /// <summary>
        /// The parallel read through the Aggregator, after configuring its local cache if requested.
        /// </summary>
        /// <param name="cacheCapacity">Null: no local cache; 0: the default capacity, sized on the collection.</param>
        private static async Task ReadThroughAggregator(Aggregator aggregator, string collection,
            CollectionInformation info, int threads, int? cacheCapacity)
        {
            Func<CacheStatistics?>? cacheStatistics = null;

            if (cacheCapacity != null)
            {
                var capacity = cacheCapacity > 0 ? cacheCapacity.Value : Math.Max(1, info.Count / DefaultLocalCacheDivisor);
                aggregator.ConfigureLocalCache(collection, capacity);
                cacheStatistics = () => aggregator.GetStatistics().GetValueOrDefault(collection);

                Console.WriteLine($"Local cache of {capacity:N0} items ({100.0 * capacity / info.Count:N1}% of the collection)");
            }

            await ReadDataInParallel(ids => aggregator.QueryRawDataByPrimaryKey(collection, ids), info.Count, threads,
                cacheStatistics);
        }

        /// <summary>
        /// Queries random primary keys from <paramref name="threads"/> concurrent callers, for each batch size: once
        /// with a single caller as the baseline, then with all of them. Every call uses new random keys. With a
        /// client free of contention, throughput grows with the callers until the server or the network saturates;
        /// a speedup well below the number of callers while the client CPU is not saturated points at locking.
        /// </summary>
        /// <param name="query">A query by primary keys through the Aggregator, which can be called concurrently.</param>
        /// <param name="maxId">Items are fed with primary keys 0..count-1, so the collection size gives the key range.</param>
        /// <param name="cacheStatistics">The local cache's cumulative statistics, if one is used.</param>
        private static async Task ReadDataInParallel(Func<long[], Task<List<byte[]>>> query, int maxId, int threads,
            Func<CacheStatistics?>? cacheStatistics)
        {
            Console.WriteLine($"Parallel read: {threads} concurrent callers, {ParallelRunSeconds} s per run, " +
                              $"{Environment.ProcessorCount} logical processors on the client");

            var duration = TimeSpan.FromSeconds(ParallelRunSeconds);

            foreach (var batchSize in ParallelBatchSizes)
            {
                await RunParallelReads(query, maxId, batchSize, threads, TimeSpan.FromSeconds(ParallelWarmUpSeconds),
                    cacheStatistics);

                ParallelReadRun? baseline = null;
                if (threads > 1)
                {
                    baseline = await RunParallelReads(query, maxId, batchSize, 1, duration, cacheStatistics);
                    baseline.Print(null);
                }

                var run = await RunParallelReads(query, maxId, batchSize, threads, duration, cacheStatistics);
                run.Print(baseline);
            }
        }

        private sealed record ParallelReadRun(int BatchSize, int Threads, long Calls, TimeSpan Elapsed,
            double ClientCpuPercent, double[] LatenciesMs, CacheStatistics? Cache)
        {
            public double CallsPerSecond => Calls / Elapsed.TotalSeconds;

            public void Print(ParallelReadRun? baseline)
            {
                Array.Sort(LatenciesMs);
                double Percentile(double p) => LatenciesMs[(int)Math.Ceiling(p * LatenciesMs.Length) - 1];

                var callers = Threads == 1 ? "1 caller" : $"{Threads} callers";
                Console.WriteLine($"Reading {BatchSize} objects per call, {callers}: {Calls:N0} calls in " +
                                  $"{Elapsed.TotalMilliseconds:N0} ms");
                Console.WriteLine($"  throughput: {CallsPerSecond:N0} calls/s, {CallsPerSecond * BatchSize:N0} objects/s" +
                                  (baseline == null
                                      ? ""
                                      : $", speedup x{CallsPerSecond / baseline.CallsPerSecond:N2} over 1 caller " +
                                        $"(ideal x{Threads})"));
                Console.WriteLine($"  latency per call: p50 {Percentile(0.5):N3} ms, p95 {Percentile(0.95):N3} ms, " +
                                  $"p99 {Percentile(0.99):N3} ms, max {LatenciesMs[^1]:N3} ms");
                Console.WriteLine($"  client CPU: {ClientCpuPercent:N0}% of the machine");

                if (Cache is { Calls: > 0 })
                    Console.WriteLine($"  local cache: {100.0 * Cache.FoundInLocalCache / Cache.Calls:N1}% hits, " +
                                      $"{Cache.CallsToExternalCache:N0} lookups from the server " +
                                      $"({Cache.CallsToExternalCache / Elapsed.TotalSeconds:N0}/s)");
            }
        }

        /// <summary>
        /// <paramref name="threads"/> callers, each querying in a loop until <paramref name="duration"/> has
        /// elapsed. Keys are drawn before each call's timer starts, so latencies measure only the client and server.
        /// </summary>
        private static async Task<ParallelReadRun> RunParallelReads(Func<long[], Task<List<byte[]>>> query, int maxId,
            int batchSize, int threads, TimeSpan duration, Func<CacheStatistics?>? cacheStatistics)
        {
            var latencies = new List<double>[threads];
            var cacheBefore = cacheStatistics?.Invoke();

            var process = Process.GetCurrentProcess();
            var cpuBefore = process.TotalProcessorTime;
            var watch = Stopwatch.StartNew();

            var callers = new Task[threads];
            for (var t = 0; t < threads; t++)
            {
                var callerLatencies = latencies[t] = new List<double>(100_000);
                callers[t] = Task.Run(async () =>
                {
                    var ids = new long[batchSize];

                    while (watch.Elapsed < duration)
                    {
                        for (var i = 0; i < batchSize; i++)
                            ids[i] = Random.Shared.NextInt64(maxId);

                        var start = Stopwatch.GetTimestamp();
                        var result = await query(ids);
                        callerLatencies.Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds);

                        if (result.Count != batchSize)
                            throw new Exception($"Expected {batchSize} items, but got {result.Count} items");
                    }
                });
            }

            await Task.WhenAll(callers);
            watch.Stop();

            process.Refresh();
            var cpu = (process.TotalProcessorTime - cpuBefore).TotalMilliseconds;
            var cpuPercent = 100 * cpu / (watch.Elapsed.TotalMilliseconds * Environment.ProcessorCount);

            // the cache's statistics are cumulative: this run's share is the difference
            var cacheAfter = cacheStatistics?.Invoke();
            CacheStatistics? cache = null;
            if (cacheAfter != null)
            {
                cache = cacheAfter with
                {
                    Calls = cacheAfter.Calls - (cacheBefore?.Calls ?? 0),
                    FoundInLocalCache = cacheAfter.FoundInLocalCache - (cacheBefore?.FoundInLocalCache ?? 0),
                    CallsToExternalCache = cacheAfter.CallsToExternalCache - (cacheBefore?.CallsToExternalCache ?? 0),
                    NotFoundInExternalCache = cacheAfter.NotFoundInExternalCache - (cacheBefore?.NotFoundInExternalCache ?? 0)
                };
            }

            var all = latencies.SelectMany(l => l).ToArray();
            return new ParallelReadRun(batchSize, threads, all.Length, watch.Elapsed, cpuPercent, all, cache);
        }

        /// <param name="servers">One server, or the replicas of a cluster.</param>
        private static async Task QueryBySecondaryKey((string Host, int Port)[] servers, bool useSsl, string collection,
            CollectionInformation info, int queries)
        {
            // items are fed with secondary key id % SecondaryKeyGroups, so these are the values that exist
            var groups = Math.Min(SecondaryKeyGroups, info.Count);
            Console.WriteLine($"Each '{SecondaryIndex}' value matches about {info.Count / groups:N0} items");

            using var aggregator = new Aggregator(Concurrency, useSsl, false, 10_000, servers);

            await RunSecondaryKeyQueries(aggregator, collection, groups, Math.Max(1, queries / 10), 1); // warm-up

            var sequential = await RunSecondaryKeyQueries(aggregator, collection, groups, queries, 1);
            sequential.Print("sequential");

            var parallel = await RunSecondaryKeyQueries(aggregator, collection, groups, queries, Concurrency);
            parallel.Print($"{Concurrency} concurrent");

            if (sequential.Items == 0)
                Console.WriteLine($"No item matched: this collection was probably fed by an older PerfTest, " +
                                  $"which used a unique '{SecondaryIndex}' per item. Feed it again.");
        }

        private sealed record SecondaryKeyRun(int Queries, long Items, long Bytes, TimeSpan Elapsed, double[] LatenciesMs)
        {
            public void Print(string label)
            {
                Array.Sort(LatenciesMs);
                double Percentile(double p) => LatenciesMs[(int)Math.Ceiling(p * LatenciesMs.Length) - 1];

                var seconds = Elapsed.TotalSeconds;
                Console.WriteLine($"Secondary key, {label}: {Queries} queries, {Items:N0} items, {Bytes / 1e6:N1} MB " +
                                  $"in {Elapsed.TotalMilliseconds:N0} ms");
                Console.WriteLine($"  latency per query: p50 {Percentile(0.5):N2} ms, p95 {Percentile(0.95):N2} ms, " +
                                  $"max {LatenciesMs[^1]:N2} ms");
                Console.WriteLine($"  throughput: {Queries / seconds:N0} queries/s, {Items / seconds:N0} items/s, " +
                                  $"{Bytes / 1e6 / seconds:N1} MB/s");
            }
        }

        private static async Task<SecondaryKeyRun> RunSecondaryKeyQueries(Aggregator aggregator, string collection,
            int groups, int queries, int parallelism)
        {
            long items = 0, bytes = 0;
            var latencies = new double[queries];

            var watch = Stopwatch.StartNew();

            await Parallel.ForAsync(0, queries, new ParallelOptions { MaxDegreeOfParallelism = parallelism },
                async (query, cancellationToken) =>
                {
                    var start = Stopwatch.GetTimestamp();
                    long queryItems = 0, queryBytes = 0;

                    await foreach (var (_, data) in aggregator.StreamRawDataBySecondaryKey(collection, SecondaryIndex,
                                       Random.Shared.Next(groups), cancellationToken))
                    {
                        queryItems++;
                        queryBytes += data.Length;
                    }

                    latencies[query] = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
                    Interlocked.Add(ref items, queryItems);
                    Interlocked.Add(ref bytes, queryBytes);
                });

            return new SecondaryKeyRun(queries, items, bytes, watch.Elapsed, latencies);
        }

        /// <param name="documents">The collection's documents: through a Connector, or through the Aggregator.</param>
        private static async Task StreamData(IAsyncEnumerable<(long PrimaryKey, byte[] Data)> documents)
        {
            var watch = Stopwatch.StartNew();

            long count = 0;

            await foreach (var _ in documents)
            {
                count++;

                if (count % 100_000 == 0)
                    Console.Write('.');
            }

            watch.Stop();

            Console.WriteLine();
            Console.WriteLine($"Streamed {count} items in {watch.ElapsedMilliseconds} ms");
        }

        private static async Task QueryByBatch(Func<long[], Task<List<byte[]>>> query, int batchSize, int iterations,
            int maxId)
        {
            Random random = new Random();

            long[] ids = new long[batchSize];

            for (int i = 0; i < batchSize; i++)
                ids[i] = random.NextInt64(maxId);

            for (int i = 0; i < iterations; i++)
            {
                var result = await query(ids);
                if (result.Count != batchSize)
                {
                    throw new Exception($"Expected {batchSize} items, but got {result.Count} items");
                }
            }
        }


        static IEnumerable<Item> GetItems(int count, int smallObjectSize, int largeObjectSize)
        {
            for (int i = 0; i < count; i++)
            {
                var data = new byte[i % 2 == 0 ? smallObjectSize : largeObjectSize];
                new Random().NextBytes(data);
                yield return new Item(data, i, i % SecondaryKeyGroups);
            }
        }

        private static async Task FeedData(Connector connector, string collection, int count)
        {

            try
            {
                await connector.CreateCollection(collection, "id", "name");

                // a time-based version is unique per run, so repeated feeds never collide with an existing version;
                // UTC and "_", like the Aggregator: one collection can be fed both ways, and the server orders
                // versions by name
                string version = DateTime.UtcNow.ToString("yyyyMMdd_HHmmss");
                Console.WriteLine($"Feeding {count} items into '{collection}' as version {version}");

                var watch = Stopwatch.StartNew();
                await connector.FeedCollection(collection, version, GetItems(count, 100, 500));

                watch.Stop();
                Console.WriteLine($"Feeding {count} items items took {watch.ElapsedMilliseconds} ms");
            }
            catch (Exception e)
            {
                Console.WriteLine(e.Message);

            }

        }
    }
}
