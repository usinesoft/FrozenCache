# FrozenCache.Client

.NET client for [FrozenCache](https://github.com/usinesoft/FrozenCache), a feed-and-read cache server. Data is
fed into a *collection* as an immutable, versioned snapshot; once fed, a version is read concurrently by many
clients and never changes. Feeding a new version atomically replaces the previous one for subsequent reads.

The client talks to one server or to several replicas of the same data:

- feeds go to every connected replica in parallel, as one new version;
- reads are spread across the replicas that have the latest version, and move to another replica when one fails;
- connections are pooled, and a watchdog reconnects to a replica when it is back; queries by primary key, and by
  secondary key as a list (`QueryBySecondaryKey`), share a few multiplexed connections per server (many queries in
  flight on each), with servers that support them;
- an optional local LRU cache answers repeated primary-key lookups without a round trip, and is cleared by each
  new version.

Targets .NET 8 and .NET 10. Use the same version of the client and the server.

On Linux, don't set `DOTNET_SYSTEM_NET_SOCKETS_INLINE_COMPLETIONS=1` in an application that uses this client: parts
of it read and write sockets synchronously, which can block for good on the runtime's socket threads.

## Install

```bash
dotnet add package FrozenCache.Client
dotnet add package MessagePack   # or any other serializer, for the typed API below
```

## Quick start

```csharp
using CacheClient;
using MessagePack;

[MessagePackObject]
public class Product
{
    [Key(0)] public long Id { get; set; }
    [Key(1)] public long CategoryId { get; set; }
    [Key(2)] public string Name { get; set; } = "";
}

// pool of 4 connections per server; one entry per replica
await using var aggregator = new Aggregator(4, ("cache-01", 5123), ("cache-02", 5123));

// primary key "id", then the secondary indexes; nothing changes if it already exists with the same keys
await aggregator.DeclareCollection("products", "id", "categoryId");

// how the type is serialized, then one key per declared index, in the same order
aggregator.RegisterTypedCollection<Product>("products",
    p => MessagePackSerializer.Serialize(p),
    bytes => MessagePackSerializer.Deserialize<Product>(bytes),
    p => p.Id,
    p => p.CategoryId);

// a new version on every replica; the items are streamed, not held in memory
await aggregator.FeedCollection("products", LoadProducts());

List<Product> some = await aggregator.QueryByPrimaryKey<Product>("products", 1, 2, 3);
List<Product> inCategory = await aggregator.QueryBySecondaryKey<Product>("products", "categoryId", 12);

// repeated single-key lookups from memory, up to 100,000 keys
aggregator.ConfigureLocalCache("products", 100_000);
```

Dispose the `Aggregator` when done: it stops the watchdogs and closes the connections.

`Connector`, a single connection with a raw `byte[]` API, is there for tools and admin tasks.

## Documentation

The [project's README](https://github.com/usinesoft/FrozenCache#client-api) documents the whole client API,
running the server, versions and consistency, and the HTTP endpoints. A Rust client with the same protocol is
published as the [`frozencache-client`](https://crates.io/crates/frozencache-client) crate.

## License

MIT
