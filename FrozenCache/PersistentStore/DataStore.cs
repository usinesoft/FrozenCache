using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Serialization;
using Messages;
using Microsoft.Extensions.Logging;
using PersistentStore.Statistics;

namespace PersistentStore;

/// <summary>
///     A store contains indexed persistent collections of items.
/// </summary>
public sealed class DataStore : IDataStore, IAsyncDisposable, IDisposable
{
    private readonly Dictionary<string, CollectionStore> _collectionStores = new();

    private Dictionary<string, CollectionMetadata> _metadataByCollection = new();

    /// <summary>
    ///     One lock per collection name, serializing its feed attempts end-to-end (from <see cref="BeginFeed" />
    ///     through <see cref="EndFeed" /> or <see cref="AbortFeed" />). Without this, a feed that fails right
    ///     after a client disconnect and a subsequent retry under the same version name could race each
    ///     other's on-disk cleanup/creation of the same version directory - e.g. the retry deleting or
    ///     recreating files the crashed attempt's own abort is still in the middle of touching.
    /// </summary>
    private readonly ConcurrentDictionary<string, SemaphoreSlim> _feedLocks = new();

    private SemaphoreSlim GetFeedLock(string collectionName) =>
        _feedLocks.GetOrAdd(collectionName, static _ => new SemaphoreSlim(1, 1));

    /// <summary>
    ///     Lookup statistics by collection name. Owned here rather than by <see cref="CollectionStore" /> (which
    ///     exists once per version) so that the history survives new feeds.
    /// </summary>
    private readonly ConcurrentDictionary<string, CollectionMonitor> _monitors = new();

    private CollectionMonitor GetMonitor(string collectionName) =>
        _monitors.GetOrAdd(collectionName, static _ => new CollectionMonitor());


    public DataStore(string rootPath, IndexType primaryIndexType)
    {
        RootPath = rootPath;
        PrimaryIndexType = primaryIndexType;

        if (!Directory.Exists(RootPath)) Directory.CreateDirectory(RootPath);
    }

    private IndexType PrimaryIndexType { get; }

    public static void Drop(string path)
    {
        if (Directory.Exists(path))
            Directory.Delete(path, true);
    }

    private string RootPath { get; }


    private static readonly string MetadataFileName = "metadata.json";

    public bool CreateCollection(CollectionMetadata metadata)
    {
        var path = Path.Combine(RootPath, metadata.Name);

        if (Directory.Exists(path))
        {
            var jsonMetadata = File.ReadAllText(Path.Combine(path, MetadataFileName));


            var currentMetadata =
                JsonSerializer.Deserialize<CollectionMetadata>(jsonMetadata,
                    AppJsonSerializerContext.Default.CollectionMetadata) ??
                throw new CacheException("Failed to deserialize existing collection metadata");
            
            if (!currentMetadata.IsCompatibleWith(metadata))
                throw new CacheException(
                    $"Collection {metadata.Name} already exists with different schema.");

            // if the collection already exists, and it is compatible we ignore the request
            return false;
        }

        Directory.CreateDirectory(path);
        //metadata is stored as json in the collection root path
        var json = JsonSerializer.Serialize(metadata, AppJsonSerializerContext.Default.CollectionMetadata);
        File.WriteAllText(Path.Combine(path, MetadataFileName), json);

        LoadCollectionsMetadata();
        return true;
    }


    private void LoadCollectionsMetadata()
    {
        var collectionDirs = Directory.EnumerateDirectories(RootPath).ToList();

        var collections = new CollectionMetadata[collectionDirs.Count];

        for (var i = 0; i < collectionDirs.Count; i++)
        {
            var dir = collectionDirs[i];
            var metadataPath = Path.Combine(dir, MetadataFileName);
            if (!File.Exists(metadataPath)) throw new CacheException(ErrorMessages.MetadataFileNotFound(dir));
            var json = File.ReadAllText(metadataPath);
            collections[i] =
                JsonSerializer.Deserialize<CollectionMetadata>(json,
                    AppJsonSerializerContext.Default.CollectionMetadata) ??
                throw new CacheException(ErrorMessages.FailedToDeserializeCollectionMetadata);

            // get available versions; a version without the completion marker is a feed that never
            // finished (crashed/disconnected client) and must not be surfaced
            var versions = Directory.EnumerateDirectories(dir)
                .Where(IsVersionComplete)
                .Select(Path.GetFileName)
                .Where(name => name != MetadataFileName)
                .OrderBy(x => x)
                .ToList();

            if (versions.Count > 0)
                collections[i].LastVersion = versions[^1];
        }

        _metadataByCollection = collections.ToDictionary(c => c.Name, c => c);
    }

    /// <summary>
    /// A version directory is only valid once its data has been fully written, flushed and indexed -
    /// signaled by the presence of the <see cref="Consts.CompletedMarkerDirectoryName" /> marker. Its absence
    /// means the feed that created it never completed.
    /// </summary>
    private static bool IsVersionComplete(string versionDirectoryPath)
    {
        return Directory.Exists(Path.Combine(versionDirectoryPath, Consts.CompletedMarkerDirectoryName));
    }

    /// <summary>
    /// Deletes complete version directories of a collection beyond <see cref="CollectionMetadata.MaxVersionsToKeep" />,
    /// oldest first. The current (newest) version is always kept, even if the configured limit is 0 or negative.
    /// </summary>
    private static void PruneOldVersions(string collectionPath, CollectionMetadata metadata, ILogger? logger = null)
    {
        var completeVersionsDirectories = Directory.EnumerateDirectories(collectionPath)
            .Where(IsVersionComplete)
            .OrderBy(x => x)
            .ToList();

        var maxVersionsToKeep = Math.Max(1, metadata.MaxVersionsToKeep);
        var versionsToPrune = completeVersionsDirectories.Count - maxVersionsToKeep;

        for (var i = 0; i < versionsToPrune; i++)
        {
            logger?.LogInformation(
                "Pruning old version {Version} of collection {CollectionName}: retention limit is {MaxVersionsToKeep}",
                Path.GetFileName(completeVersionsDirectories[i]), metadata.Name, maxVersionsToKeep);

            try
            {
                // remove the completion marker first, so that it is removed at startup even if the next line fails
                Directory.Delete(Path.Combine(completeVersionsDirectories[i], Consts.CompletedMarkerDirectoryName));
                Directory.Delete(completeVersionsDirectories[i], true);
            }
            catch (Exception e)
            {
                // Its segment files may still be memory-mapped by a client that's mid-read (a point lookup,
                // or a long-running StreamAllData) when this version was superseded - CollectionStore defers
                // the actual file disposal until that read finishes, so deletion can legitimately fail here.
                // Leave the directory in place; it will be reconsidered - and should succeed - next time a
                // feed or startup triggers pruning again.
                logger?.LogWarning(e,
                    "Could not prune old version {Version} of collection {CollectionName}, likely still in use by an active read; will retry later",
                    Path.GetFileName(completeVersionsDirectories[i]), metadata.Name);
            }
        }
    }

    public void DropCollection(string name)
    {
        var path = Path.Combine(RootPath, name);

        if (!Directory.Exists(path)) throw new CacheException("Collection not found");

        // A feed of this collection - running, or still discarding an aborted version - holds its files open: the
        // recursive delete below would then fail part way, leaving a collection folder without metadata.json, which
        // makes every later CreateCollection fail. The feed lock is held until that cleanup is done (quick after an
        // abort); a feed still running after the wait is reported instead, with nothing touched.
        var feedLock = GetFeedLock(name);
        if (!feedLock.Wait(TimeSpan.FromSeconds(10)))
            throw new CacheException(
                $"Cannot drop collection '{name}': it is being fed. Please retry once the feed is over.");

        try
        {
            DropCollectionUnderFeedLock(name, path);
        }
        finally
        {
            feedLock.Release();
        }
    }

    private void DropCollectionUnderFeedLock(string name, string path)
    {
        // Fail fast, before touching anything, if a client is actively streaming this collection. Calling
        // Dispose() anyway would "succeed" by deferring - but that silently finishes the job once the stream
        // ends on its own, even though this drop was never actually completed. Checking first keeps a failed
        // drop a true no-op: the collection stays fully intact and queryable until a retry actually succeeds.
        if (_collectionStores.TryGetValue(name, out var store))
        {
            if (store.IsBeingStreamed)
                throw new CacheException(
                    $"Cannot drop collection '{name}': it is currently being streamed by a client. Please retry shortly.");

            store.Dispose();
        }

        try
        {
            Directory.Delete(path, true);
        }
        catch (IOException)
        {
            // A stream may have started in the narrow window between the check above and this delete. Same
            // deal: report it clearly rather than leaking a raw file-locked message.
            throw new CacheException(
                $"Cannot drop collection '{name}': its data is still in use, likely by a client that just started streaming it. Please retry shortly.");
        }

        _collectionStores.Remove(name);
        _monitors.TryRemove(name, out _);

        LoadCollectionsMetadata();
    }


    private bool _opened;


    public void Open(ILogger? logger = null)
    {
        if (_opened)
            throw new CacheException("DataStore is already opened");

        _opened = true;

        _metadataByCollection.Clear();

        Directory.EnumerateDirectories(RootPath).ToList().ForEach(dir =>
        {
            var metadataPath = Path.Combine(dir, MetadataFileName);

            if (!File.Exists(metadataPath)) throw new CacheException(ErrorMessages.MetadataFileNotFound(dir));

            var json = File.ReadAllText(metadataPath);

            var metadata =
                JsonSerializer.Deserialize<CollectionMetadata>(json,
                    AppJsonSerializerContext.Default.CollectionMetadata) ??
                throw new CacheException(ErrorMessages.FailedToDeserializeCollectionMetadata);

            var allVersionsDirectories = Directory.EnumerateDirectories(dir)
                .OrderBy(x => x)
                .ToList();

            var completeVersionsDirectories = allVersionsDirectories.Where(IsVersionComplete).ToList();

            // proactively remove versions left behind by a feed that never completed (crashed/disconnected
            // client): they are missing the completion marker and must not linger on disk
            foreach (var incompleteVersionDirectory in allVersionsDirectories.Except(completeVersionsDirectories))
            {
                logger?.LogWarning(
                    "Removing incomplete version {Version} of collection {CollectionName}: the feed that created it never completed",
                    Path.GetFileName(incompleteVersionDirectory), metadata.Name);

                Directory.Delete(incompleteVersionDirectory, true);
            }

            // enforce the collection's configured version retention limit
            PruneOldVersions(dir, metadata, logger);

            completeVersionsDirectories = Directory.EnumerateDirectories(dir)
                .Where(IsVersionComplete)
                .OrderBy(x => x)
                .ToList();

            var lastVersion = completeVersionsDirectories.Count > 0
                ? Path.GetFileName(completeVersionsDirectories[^1])
                : null;

            metadata.LastVersion = lastVersion;

            _metadataByCollection[metadata.Name] = metadata;

            logger?.LogInformation("Opening collection {CollectionName} with last version {LastVersion}",
                metadata.Name, lastVersion);

            if (completeVersionsDirectories.Count > 0)
                _collectionStores[metadata.Name] =
                    new CollectionStore(completeVersionsDirectories[^1], metadata.Indexes.Count, logger,
                        metadata.FileSize, metadata.MaxItemsInFile, PrimaryIndexType, GetMonitor(metadata.Name));

            logger?.LogInformation("Collection {CollectionName} opened with last version {LastVersion}",
                metadata.Name, lastVersion);
        });
    }

    public List<byte[]> GetByPrimaryKey(string collectionName, long keyValue)
    {
        return _collectionStores[collectionName].GetByFirstKey(keyValue);
    }

    public int ReadByPrimaryKey(string collectionName, long keyValue, IDocumentSink sink)
    {
        return _collectionStores[collectionName].ReadByFirstKey(keyValue, sink);
    }

    public IEnumerable<(long PrimaryKey, byte[] Data)> StreamAllData(string collectionName)
    {
        return _collectionStores[collectionName].GetAllItems();
    }

    public int ReadBySecondaryIndex(string collectionName, string indexName, long keyValue, IDocumentSink sink)
    {
        var metadata = _metadataByCollection[collectionName];

        var position = metadata.GetIndexPosition(indexName) ??
                       throw new CacheException(ErrorMessages.CollectionHasNoIndexNamed(collectionName, indexName));

        return _collectionStores[collectionName].ReadByKey(position, keyValue, sink);
    }

    public IEnumerable<(long PrimaryKey, byte[] Data)> StreamBySecondaryIndex(string collectionName, string indexName, long keyValue)
    {
        var metadata = _metadataByCollection[collectionName];

        var position = metadata.GetIndexPosition(indexName) ??
                        throw new CacheException(ErrorMessages.CollectionHasNoIndexNamed(collectionName, indexName));

        return _collectionStores[collectionName].GetBySecondaryIndex(position, keyValue);
    }

    private CollectionStore BeginFeed(string collectionName, string newVersion)
    {
        if (!_opened)
            throw new CacheException("DataStore is not opened. Call Open() before feeding collections.");

        var path = Path.Combine(RootPath, collectionName);

        if (!Directory.Exists(path))
            throw new CacheException($"Collection {collectionName} not found. Call CreateCollection()");

        var metadataPath = Path.Combine(path, MetadataFileName);
        if (!File.Exists(metadataPath)) throw new CacheException(ErrorMessages.MetadataFileNotFound(path));

        var json = File.ReadAllText(metadataPath);

        var collectionMetadata =
            JsonSerializer.Deserialize<CollectionMetadata>(json, AppJsonSerializerContext.Default.CollectionMetadata) ??
            throw new CacheException(ErrorMessages.FailedToDeserializeCollectionMetadata);

        var versionPath = Path.Combine(path, newVersion);
        if (Directory.Exists(versionPath))
        {
            if (IsVersionComplete(versionPath))
                throw new CacheException($"Version {newVersion} already exits");

            // A previous feed of this exact version crashed or was aborted before completing (no .complete
            // marker) - most likely still in the middle of being cleaned up by its own abort path. Safe to
            // remove and retry under the same name rather than fail: mirrors the same self-healing already
            // done for incomplete versions found at startup (see Open()). Otherwise, retrying a feed shortly
            // after a crash could spuriously race the crashed attempt's own (still in-flight) cleanup.
            Directory.Delete(versionPath, true);
        }

        var collectionStore = new CollectionStore(versionPath, collectionMetadata.Indexes.Count,
            null, collectionMetadata.FileSize, collectionMetadata.MaxItemsInFile, PrimaryIndexType,
            GetMonitor(collectionName));

        return collectionStore;
    }

    private void EndFeed(CollectionStore collectionStore, string collectionName)
    {
        ArgumentNullException.ThrowIfNull(collectionStore);

        // flush data to disk and build the index
        collectionStore.EndOfFeed();

        // only now that data and index are safely on disk can this version be marked as valid
        Directory.CreateDirectory(Path.Combine(collectionStore.StoragePath, Consts.CompletedMarkerDirectoryName));

        // Replace previous version if any. CollectionStore.Dispose() defers the actual cleanup if a stream
        // is currently reading this exact instance (a point lookup wouldn't hold a reference this long, so
        // this only matters for StreamAllData) - it resolves itself once that stream finishes.
        if (_collectionStores.TryGetValue(collectionName, out var store)) store.Dispose();
        _collectionStores[collectionName] = collectionStore;

        if (_metadataByCollection.TryGetValue(collectionName, out var metadata))
            PruneOldVersions(Path.Combine(RootPath, collectionName), metadata);

        LoadCollectionsMetadata();
    }

    public int FeedCollection(string collectionName, string newVersion, IEnumerable<Item> items)
    {
        var feedLock = GetFeedLock(collectionName);
        feedLock.Wait();
        try
        {
            var collectionStore = BeginFeed(collectionName, newVersion);

            var itemsCount = 0;
            try
            {
                foreach (var item in items)
                {
                    collectionStore.StoreNewDocument(item);
                    itemsCount++;
                }
            }
            catch
            {
                AbortFeed(collectionStore);
                throw;
            }

            EndFeed(collectionStore, collectionName);

            return itemsCount;
        }
        finally
        {
            feedLock.Release();
        }
    }

    public async Task<int> FeedCollectionAsync(string collectionName, string newVersion, IAsyncEnumerable<Item> items)
    {
        var feedLock = GetFeedLock(collectionName);
        await feedLock.WaitAsync();
        try
        {
            var collectionStore = BeginFeed(collectionName, newVersion);

            var itemsCount = 0;
            try
            {
                await foreach (var item in items)
                {
                    collectionStore.StoreNewDocument(item);
                    itemsCount++;
                }
            }
            catch
            {
                AbortFeed(collectionStore);
                throw;
            }

            EndFeed(collectionStore, collectionName);

            return itemsCount;
        }
        finally
        {
            feedLock.Release();
        }
    }

    /// <summary>
    ///     Discards a collection store that failed while being fed: releases its file handles and deletes the
    ///     partially-written version directory so it doesn't linger as a broken, half-indexed version.
    /// </summary>
    private static void AbortFeed(CollectionStore collectionStore)
    {
        var storagePath = collectionStore.StoragePath;
        collectionStore.Dispose();

        if (Directory.Exists(storagePath))
            Directory.Delete(storagePath, true);
    }

    public CollectionsDescription GetCollectionInformation()
    {
        var description = new CollectionsDescription
        {
            Collections = new CollectionInformation[_collectionStores.Count]
        };


        var index = 0;
        foreach (var store in _collectionStores)
        {
            var collectionName = store.Key;

            var collectionMetadata = _metadataByCollection[collectionName];

            var collectionInfo = new CollectionInformation
            {
                Count = store.Value.ObjectCount,
                Keys = collectionMetadata.Indexes.Select(i => i.Name).ToArray(),
                LastVersion = collectionMetadata.LastVersion!,
                MaxObjectsPerSegment = collectionMetadata.MaxItemsInFile,
                SegmentFileSize = collectionMetadata.FileSize,
                SizeInBytes = store.Value.TotalSizeInBytes,
                Name = collectionName
            };

            description.Collections[index++] = collectionInfo;
        }

        return description;
    }

    public CollectionMetadata? GetCollectionMetadata(string collectionName)
    {
        return _metadataByCollection.GetValueOrDefault(collectionName);
    }

    public MonitoringItem[]? GetMonitoring(string collectionName)
    {
        if (!_metadataByCollection.ContainsKey(collectionName))
            return null;

        // a collection that was never fed or queried has no monitor yet
        return _monitors.TryGetValue(collectionName, out var monitor) ? monitor.GetHistory() : [];
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var collectionStore in _collectionStores.Values) await collectionStore.DisposeAsync();
    }

    public void Dispose()
    {
        foreach (var collectionStore in _collectionStores.Values) collectionStore.Dispose();
    }
}

[JsonSerializable(typeof(CollectionMetadata))]
internal partial class AppJsonSerializerContext : JsonSerializerContext
{
}