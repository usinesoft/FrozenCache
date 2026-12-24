# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

FrozenCache is a feed-and-read cache server. Data is fed into a *collection* as an immutable, versioned
snapshot; once fed, a version can be read concurrently by many clients but never mutated. Feeding a new
version atomically replaces the previous one for subsequent reads. It's a custom TCP protocol + memory-mapped
file storage engine, not a wrapper around an existing database.

All source lives under `FrozenCache/` (the repo root has only this file and `README.md`); the solution file is
`FrozenCache/FrozenCache.sln`.

## Build, test, run

Always run these from `FrozenCache/FrozenCache/` (the directory containing the `.sln`).

```
dotnet build FrozenCache.sln
dotnet test --project UnitTests/UnitTests.csproj
dotnet test --project UnitTests/UnitTests.csproj --filter "FullyQualifiedName~IntegrationTest"
dotnet test --project UnitTests/UnitTests.csproj --filter "Name=FeedCollection"
dotnet run --project FrozenCache/FrozenCache.csproj
```

Tests use NUnit (not xUnit/MSTest) — filter with `Name=`, `FullyQualifiedName~`, or `TestCategory=` accordingly.
Tests run on Microsoft.Testing.Platform (MTP), not VSTest: `UnitTests` sets `EnableNUnitRunner` and builds as an
executable, and the repo-root `global.json` switches `dotnet test` to MTP mode, which requires `--project` (or
`--solution`) instead of a positional path. NUnit's MTP runner keeps the `--filter` syntax above; it does not support
MTP's `--treenode-filter`. The built `UnitTests` executable can also be run directly with the same options.

Coverage uses `coverlet.MTP` (`coverlet.collector`/`coverlet.msbuild` don't work under MTP). From the repo root:

```
dotnet test --project FrozenCache/UnitTests/UnitTests.csproj --coverlet --coverlet-output-format opencover --coverlet-output-format cobertura --coverlet-file-prefix UnitTests --results-directory coverage
```

Reports land in `coverage/` (git-ignored) as `UnitTests.coverage.<format>.<timestamp>.xml` — coverlet appends the
timestamp even with a prefix, so consumers must use a wildcard (e.g. `coverage/*.opencover.*.xml`). OpenCover is the
format SonarQube's C# analyzer reads. Only assemblies referenced by `UnitTests` are measured, so the `FrozenCache`
exe and the tools are absent. CI collects coverage on the Debug leg and uploads it as the `coverage` artifact.
All projects target `net10.0` (`Messages` and `CacheClient`, the client NuGet package, included). `PersistentStore` and `ProfilingTool` use `AllowUnsafeBlocks` (memory-mapped file pointer access).

The .NET client ships as one NuGet package, `FrozenCache.Client` (`dotnet pack FrozenCache/CacheClient/CacheClient.csproj`):
`Messages` is not a package of its own (the id `Messages` is someone else's on nuget.org) but a `PrivateAssets="all"`
project reference whose assembly `CacheClient.csproj` puts into the package (target `IncludeMessagesInPackage`), so
`CacheClient.csproj` must repeat `Messages`' package references. Shared package metadata, symbols and SourceLink are in
`FrozenCache/Packaging.props`, imported by `CacheClient` only. The Rust `frozencache-client` crate is published from
`rust/` (`perftest` has `publish = false`). CI (`dotnet-desktop.yml`) builds the server packages, the `.nupkg` and the `.crate`
on every run, versioned `0.0.0-ci.<run number>`; pushing a tag `v<version>` on a commit of `main` builds them with that version
(`-p:Version`, and the `[workspace.package]` version rewritten) and releases them: GitHub release, nuget.org, crates.io
(secrets `NUGET_API_KEY`, `CARGO_REGISTRY_TOKEN`). There is no other release workflow. The version numbers in the repository
(`0.0.0-dev`, `0.1.0`) are never released.

`build-package.ps1` (repo root; Windows PowerShell 5.1 or `pwsh`) publishes the server and PerfTest as Native AOT
Release for the current OS, as CI's `publish-aot` job does, builds the Rust `perftest` (`cargo build --release`;
`-SkipRust` to leave it out), and zips them into `artifacts/` (git-ignored) with the release packages' layout
(`FrozenCache/`, `PerfTest/`) plus `perftest-rust/`.

There is no separate lint step; `dotnet build` surfaces analyzer warnings (Roslyn + SonarAnalyzer-style `S`-prefixed
rule suppressions appear inline, e.g. `#pragma warning disable S6667`).

The server host project (`FrozenCache/FrozenCache.csproj`) is AOT-published (`PublishAot=true`) and uses
`WebApplication.CreateSlimBuilder` — avoid adding reflection-heavy APIs or non-source-generated JSON serialization
to that project; JSON types must be registered on the `JsonSerializerContext` in `Program.cs`.

## Project layout and dependency direction

```
Messages          <- wire protocol (MessagePack DTOs, MessageType enum, TCP framing helpers). No project deps.
PersistentStore    <- storage engine (memory-mapped files, indexes). Depends on Messages.
FrozenCache.Server <- TCP server engine (HostedTcpServer, ServerSettings). Depends on Messages, PersistentStore only
                       — deliberately does not depend on CacheClient, so tests and tools can exercise the server
                       without pulling in the ASP.NET Core host.
FrozenCache        <- server host exe (ASP.NET Core minimal API hosting FrozenCache.Server's HostedTcpServer as
                       an IHostedService). Depends on FrozenCache.Server, Messages, PersistentStore.
CacheClient        <- client library (connection pooling, aggregation across replicas, local LRU cache).
                       Depends on Messages only.
ProfilingTool       <- perf-testing console app; hosts FrozenCache.Server's HostedTcpServer in-process and feeds
                       data through the real TCP path. Depends on CacheClient, FrozenCache.Server, Messages,
                       PersistentStore.
PerfTest            <- another standalone perf/load console app driving a running server (localhost:5123 by
                       default, see --server), or a cluster of replicas through the Aggregator (--servers
                       host1:port1+host2:port2). Depends on CacheClient, Messages only.
UnitTests           <- NUnit tests; depends on CacheClient, FrozenCache.Server, Messages, PersistentStore -
                       deliberately not on the FrozenCache exe itself.
Dashboard           <- Angular 21 app (not a .NET project), served by the FrozenCache exe at the root (/). Talks to the
                       server only through its HTTP API (GET /collections, /collections/{name}/monitoring).
```

`rust/` (repo root, outside the .NET solution) is a Cargo workspace porting the client to Rust:
`frozencache-client` (`Connector`, `Aggregator` with its `ConnectorPool`s and local cache; typed collections via the
`CacheObject` trait) and `perftest` (same CLI and output as the .NET PerfTest, `--servers` included). It must stay wire-compatible with the .NET server: `frozencache-client/src/protocol.rs`
mirrors `Messages` (MessageType values, the field order of every `[Key(n)]` DTO, the 8-byte framing, the feed/stream
batch format), and its tests assert byte-for-byte equality with encodings produced by the .NET code. **Any change to
`Messages` (new message type, new or reordered field, batch format) must be mirrored there**, with the reference
vectors regenerated from .NET. `cargo test` runs the protocol tests; with `FROZENCACHE_TEST_SERVER=host:port` (and
`FROZENCACHE_TEST_TLS=1` for a TLS server) it also runs end-to-end tests against a running .NET server, and with
`FROZENCACHE_TEST_SERVERS=host1:port1+host2:port2` the Aggregator tests against two. `rust/README.md` lists where the
Rust Aggregator deliberately differs from the .NET one.

The `FrozenCache` exe's build runs `npm ci` (if `node_modules` is missing) and `npm run build` in `Dashboard/`
(target `BuildDashboard`, incremental on the dashboard sources), then ships `dist/FrozenCacheDashboard/browser` as a
`dashboard` folder next to the executable (target `IncludeDashboard`, as `None` items before `AssignTargetPaths`, so
build and publish output both get it). Deliberately not `wwwroot`: the Web SDK treats that as static web assets,
copied only on publish, while the server always serves from its own directory. `-p:SkipDashboard=true` builds without
Node. The Angular app uses base href `/` (old `/dashboard` links redirect there) and absolute API paths; `npm start` proxies them to
`localhost:5213` (`proxy.conf.json`). Charts are hand-written SVG columns (`column-chart`), no chart library;
`collection-card` groups the server's per-minute statistics into 1/5/15-minute buckets for the 1/6/24-hour ranges
(durations weighted by calls). Their two series colors are tokens in `src/styles.css`, validated for colorblind
separation and >= 3:1 contrast on both card surfaces.

`Messages` and `PersistentStore` must stay free of dependencies on `FrozenCache.Server`/`FrozenCache`/`CacheClient`
— the dependency graph is intentionally one-directional (protocol/storage at the bottom, server engine and client
on top, the ASP.NET Core host and test/perf tools above that). Nothing outside `FrozenCache` itself (the exe)
should ever need to reference it — `HostedTcpServer`/`ServerSettings` live in `FrozenCache.Server` precisely so
tests and tools can depend on the server engine without dragging in the web host.

## Wire protocol (`Messages`)

- Every message implements `IMessage` with a `MessageType` (`Messages/MessageType.cs`). Framing is manual:
  an 8-byte header (4-byte `MessageType` int, 4-byte body length) followed by a MessagePack-serialized body,
  written/read via `StreamingHelper.WriteMessageAsync`/`ReadMessageAsync` (`Messages/StreamingHelper.cs`).
- Adding a new message type means: add the enum value, add the MessagePack DTO, and add a case to **both**
  the serialize switch and the deserialize switch in `StreamingHelper` — the two are not derived from each
  other and will silently mismatch if only one is updated.
- `FeedItemBatchSerializer`/`IBatchSerializer` handle the bulk item-streaming path used during a feed session,
  separate from the single-message framing above.
- `StreamingHelper.WriteMessageAsync` serializes into a thread-static buffer, then copies header and body into a
  pooled frame sent in one write: the thread-static buffer must never be used across an await (the method may
  resume on another thread, and while a send is pending the same thread may serialize its next message into it;
  `WriteMessageTest` fails if it is).
- `PingMessage` and a few request types have no body — they're special-cased in `StreamingHelper` since a
  zero-length MessagePack payload is skipped entirely for latency.
- **Multiplexed connections** (`Messages/Multiplexing.cs`): a client sends `MultiplexRequest` (type 14, no body) as
  its first message and the server echoes it; from then on every frame both ways has a 12-byte header (type with
  `Multiplexing.TaggedFlag` 0x40000000 set, body length, request id) and any number of point requests (get by
  primary key, ping, collections description, query by secondary index: type 15, `QueryBySecondaryIndexRequest`,
  body MessagePack [collection, index, key], answered by one `ResultWithData`) are in flight, answered by id in any
  order. Feeds and streams are not served there (answered by a failed `StatusResponse` whose message ends with
  `Multiplexing.NotServedSuffix`, older servers included): they keep classic connections. Bodies are the usual
  MessagePack; requests up to 1 MiB (`MaxRequestBody`), answers up to 64 MiB (`MaxAnswerBody`; classic answers stay
  within 1 MiB, the classic readers' limit). An older server closes the connection on type 14, and the client falls
  back to classic connections. `rust/` mirrors the type and header (vectors in `MultiplexedConnectionTest`); the Rust
  client itself still uses classic connections.

## Storage engine (`PersistentStore`)

- `DataStore` owns all collections under a root path; each collection is a subdirectory containing
  `metadata.json` (a `CollectionMetadata`, versioned via `CollectionMetadata.IsCompatibleWith` for schema checks)
  plus one subdirectory per version. Only the newest version directory is memory-mapped at any time
  (`DataStore.Open`/`EndFeed`); older versions are pruned per `MaxVersionsToKeep`.
- `CollectionStore` is the per-version engine: data is split across `*.bin` memory-mapped files (default 1 GB /
  1M documents each, see `Consts.cs`). Each file starts with a fixed-size header region (one `PersistentObjectHeader`
  per document slot: offset, length, and index key values) followed by raw document bytes. Reading a document is a
  two-step lookup: index → `IndexEntry` (file index, offset, length) → memory-mapped read.
- Indexing is on the first key of `Item.Keys` only (the primary key); `IIndex` has two implementations chosen via
  `IndexType`/`ServerSettings.PrimaryIndexType`: `DictionaryIndex` (fast, more memory) and `OrderedIndex` (slower,
  less memory). Non-primary keys in `Item.Keys` are stored in the header but are not currently independently
  indexed/queryable.
- `IIndex.Find(key)` gives a key's entries as a `ReadOnlySpan<IndexEntry>` without allocating (a slice of
  `OrderedIndex`'s sorted arrays, or `DictionaryIndex`'s own slot); `Get` builds a list from it. `OrderedIndex` drops
  its build lists in `PostProcess` (keeping them cost as much memory as the index again).
- `IDataStore.ReadByPrimaryKey(collection, key, IDocumentSink)` hands each document to the sink as a span over the
  mapped file (`CollectionStore.ReadByFirstKey`; the default interface method copies through `GetByPrimaryKey`): the
  server writes query answers from it without an array per document. Like `GetByFirstKey`, it takes no read lease.
- Feeding is append-only and single-pass: `CollectionStore.StoreNewDocument` writes sequentially, and
  `EndOfFeed`/`CreateIndexes` runs index post-processing only once at the end — collections are not incrementally
  updatable mid-feed.
- Unsafe pointer access to memory-mapped views (`ReadBytes`/`WriteBytes`/`ReadFileMap`) assumes the caller has
  already validated offsets/lengths; there are no bounds checks at that layer.

## Server (`FrozenCache.Server/HostedTcpServer.cs`)

- One `IHostedService` runs a raw `TcpListener` alongside the normal ASP.NET Core HTTP pipeline (registered by
  `FrozenCache/Program.cs`, which is the only place `FrozenCache.Server` is hosted inside ASP.NET Core). HTTP is
  used only for `/health`, `GET /collections` and `GET /collections/{name}/monitoring` (per-minute lookup
  statistics from `PersistentStore/Statistics/CollectionMonitor`, owned per collection by `DataStore` so they
  survive new versions); all data operations (create/drop
  collection, feed, query) go over the custom TCP protocol on the port from `ServerSettings.Port`
  (`appsettings.json` → `ServerSettings:Port`, default 5123).
- Each accepted TCP connection runs its own `ClientLoop` task reading one `IMessage` at a time and dispatching
  by type; a feed session (`BeginFeedRequest`) switches the same connection into a long-lived streaming mode via
  `ReadItems`/an internal bounded `Channel<FeedItem>` until the client sends an end-of-batch marker.
- A `MultiplexRequest` switches the connection to `MultiplexedLoop` (`HostedTcpServer.Multiplexed.cs`) for good: it
  reads through a 64 KiB buffer, answers every complete request inline on the loop (point requests are short), and
  sends the answers of everything that came in together in one write (or every 1 MiB). After 50 µs on one batch
  (`InlineBatchTime`) it sends what it has and runs the rest of the batch on the thread pool.
- **Inline socket completions** (`SocketTuning.EnableInlineCompletions`, first line of `Program.Main`): on Linux the
  server sets `DOTNET_SYSTEM_NET_SOCKETS_INLINE_COMPLETIONS=1` unless it is already set (0 turns it off; no effect
  on Windows), so the code after a receive runs on the socket's polling thread instead of a thread-pool hop. Measured
  on an 8-thread Linux server (3 servers + client, 20M items): gets +42% multiplexed at 64 in flight (163K → 231K/s),
  +12% classic, +53-58% at 1 in flight; queries unchanged. Rule: nothing slow or blocking on a polling thread. Point
  requests are answered there; any other request first moves to the thread pool (`Task.Yield` in `ClientLoop`), and
  feeds and streams yield again after their acknowledgement, because they read or write the socket synchronously:
  a synchronous socket call on a polling thread waits for that same thread and never returns.
- Query answers (`ResultWithData`, both kinds of connection) are written by hand into an `AnswerBuffer` (pooled,
  one per connection): the documents are copied once, from the mapped file into the answer, and the documents'
  array header always has a 32-bit count (patched at the end; valid MessagePack, decoded by the .NET and Rust
  clients alike). A query by secondary index on a multiplexed connection is written the same way
  (`IDataStore.ReadBySecondaryIndex` → `CollectionStore.ReadByKey`: lock-free, no read lease, like a get), up to
  `AnswerBuffer.MaxBody` (64 MiB; a key with more fails at once, and the client streams it). A classic
  `StreamBySecondaryIndexRequest` gathers its acknowledgement, batches and end marker in a `BufferedStream` (64 KiB),
  so a small answer is one send instead of three.
- **Logging:** Serilog's levels come from `Logging:LogLevel` (`LogLevels.ApplyLevels`: `Default`, Information when
  absent, and one override per other entry), so `appsettings.json` and `Logging__LogLevel__Default=Warning` apply.
  Nothing is logged per request at Information or above: the console sink writes under a lock, and two lines per
  query by secondary key made every query on a server wait for it (local profile, 3 servers, 2M items: 85 % of the
  server's thread time; queries 15K/s, 87K/s once at Debug).
- Working directory is force-reset to `AppContext.BaseDirectory` at startup because Windows Service hosting
  defaults to `C:\Windows\System32`.

## Client (`CacheClient`)

- `Connector` is a single TCP connection wrapper (one request/response or one feed session at a time).
  `MultiplexedConnector` is a multiplexed connection (see the wire protocol): thread-safe, many point queries in
  flight, a waiter per request id whose answer its read loop reads, resuming the caller on the thread pool (the
  waiter is its own `IThreadPoolWorkItem`) or, with `inlineCompletions` (`ConnectorPool`/`Aggregator.InlineCompletions`,
  default off), on the read loop itself for 50 µs per read (`InlineBatchTime`), with the writer held meanwhile
  (`HoldWrites`) so the requests the resumed callers send go out in one write; failures always resume on the thread
  pool. Inline: a lone caller's get ~32 → ~21 µs, but a caller blocking between awaits would hang its connection, and
  at 64 callers gets were ~9 % slower locally. Frames queued while a write is in progress are sent together in the
  next one; a connection failure fails every request in flight
  (`ConnectionClosedException` or the I/O error) and leaves it unhealthy. `ConnectorPool.GetMultiplexed()` opens up to
  `MultiplexedConnections` (default 4) on demand and hands them out in turn (null when off, not supported by the
  server, or not connectable now); `Aggregator.QueryRawDataByPrimaryKey` uses one when it can, else a classic
  connector, and `Aggregator.MultiplexedConnections` (0 = off) sets it on every pool. Both connectors open their
  socket (and TLS) through `ConnectionOpener`. The client reads and writes sockets synchronously in places (feeds,
  connection setup): an application must not turn inline socket completions on (a 20M-item feed hung for good on
  Linux with them).
  `ConnectorPool` pools multiple `Connector`s to one server and runs a background watchdog that pings and
  reconnects on failure, flipping `IsConnected`. `Aggregator` fans a logical operation out across multiple
  `ConnectorPool`s (replicas) — queries by key (`ChoosePool(balanced: true)`) go to the pool with the fewest in flight
  (`ConnectorPool.InFlight`, `Requests`), the last one chosen on a tie, so a lone caller stays on one server
  (alternating cost it ~10 µs per get: idle servers' threads sleep); streams round-robin; `ChoosePool` allocates
  nothing; feeds go to *all* pools in parallel,
  `DeclareCollection` needs only one reachable replica (unreachable ones are skipped), and `DropCollection` requires
  all replicas to be up. `Aggregator` is `IDisposable`/`IAsyncDisposable`: disposing it stops every pool's watchdog
  and closes its connections (a disposed `ConnectorPool` reports `IsConnected == false`, so calls fail with
  `InvalidOperationException` instead of retrying it). Tests must dispose every `Aggregator`/`ConnectorPool` they
  create: undisposed watchdogs reconnecting to stopped test servers block thread-pool threads.
- `Aggregator.RegisterTypedCollection<T>` + `FeedCollection<T>`/`QueryByPrimaryKey<T>` layer typed
  serialize/deserialize/key-extraction on top of the raw `byte[]`/`Item` protocol — register a type before
  feeding/querying it by type.
- Secondary keys: `Aggregator.QueryBySecondaryKey<T>` (list: first one request on a multiplexed connection,
  `MultiplexedConnector.QueryBySecondaryIndex`, answered in one frame; on any failure there, an older server
  (`SecondaryQueriesNotServed`, remembered per connection), an answer over 64 MiB or an error, the classic stream,
  which reports the server's errors as before), `StreamBySecondaryKey<T>` and
  `StreamRawDataBySecondaryKey` (streams); `StreamAllData` streams a whole collection the same way (one replica,
  shared `StreamFromOneReplica`). Retries go to another replica only on connection failures
  (`IsConnectionFailure`: I/O errors and `ConnectionClosedException`, the `CacheException` subtype `Connector` throws
  when the server closes the connection instead of answering) — never on server-reported `CacheException`s, and for
  streams only before the first result. A stream not read to its end leaves unread batches on its connection, so it
  goes back via `ConnectorPool.Discard` (close and replace), never `Return`. Requests on a pooled connector go through
  `Aggregator.RunOn`: `Return` on success; on a connection failure close it and `MarkAsNotConnected`; after any other
  failure (server-reported error, unexpected response) `Discard`, without marking the server down. A pool that loses
  its connection completes its channel, so callers waiting in `ConnectorPool.Get` fail at once
  (`InvalidOperationException`, also thrown when no replica is connected) instead of waiting for the watchdog.
- `LruLocalCache` (per-collection, opt-in via `Aggregator.ConfigureLocalCache`) sits in front of single-key
  `QueryRawDataByPrimaryKey`/`QueryByPrimaryKey` calls only — a query for several keys goes straight to the server
  in one round trip, since the server's answer doesn't say which key each document belongs to. It caches every
  document of a key (`CachedItem.Documents`: primary keys may be duplicated) and negative lookups (a "not found"
  marker). Its lock covers only the in-memory structures, never the server fetch; a fetch that overlaps a `Clear`
  (new version) doesn't store its result. `PerfTest read --threads n --localCache` measures it under concurrency.
