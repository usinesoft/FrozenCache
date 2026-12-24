using System.Diagnostics;
using System.IO.MemoryMappedFiles;
using System.Runtime.InteropServices;
using Messages;
using Microsoft.Extensions.Logging;
using PersistentStore.Statistics;

namespace PersistentStore;

/// <summary>
///     A persistent collection inside a data store.
///     The file layout:
///     -offset 0: file header containing the offset, size and index keys for all the objects in the file.
///     -offset _documentHeaderSize * _maxDocuments : the first object binary data
/// </summary>
public sealed class CollectionStore : IAsyncDisposable, IDisposable
{
    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }


    private readonly int _numberOfKeys;

    private readonly int _documentHeaderSize;


    /// <summary>
    ///     Total size of a segment file, including the header region (one gigabyte by default).
    /// </summary>
    private readonly int _binaryFileDataSize;

    /// <summary>
    ///     Space actually available for document bytes in a segment file, i.e. <see cref="_binaryFileDataSize" />
    ///     minus the header region reserved for up to <see cref="_maxDocuments" /> document headers.
    /// </summary>
    private readonly int _maxDocumentDataSize;

    private readonly List<MemoryMappedFile> _files = [];

    /// <summary>
    ///     Maximum number of documents that can be stored in a binary file (one million by default)
    /// </summary>
    private readonly int _maxDocuments;

    /// <summary>
    ///     Set once the index has been built, either after a feed completes (<see cref="EndOfFeed" />) or after
    ///     mapping existing segment files on open. Documents can only be stored before this point, and queries
    ///     can only be answered after it.
    /// </summary>
    private bool _isReadOnly;

    private readonly List<MemoryMappedViewAccessor> _views = [];

    private MemoryMappedViewAccessor? _currentWriteView;

    private int _documentsInCurrentView;

    private int _firstFreeOffset;

    public long TotalSizeInBytes { get; private set; }
    public int ObjectCount => _primaryIndex.ObjectCount;
    
    public int NonUniqueKeys => _primaryIndex.NonUniqueKeys;

    private readonly IIndex _primaryIndex;

    /// <summary>
    ///     One index per secondary key, in declaration order (i.e. <see cref="_secondaryIndexes" />[0] indexes
    ///     <c>Item.Keys[1]</c>, [1] indexes <c>Keys[2]</c>, and so on). Always <see cref="OrderedIndex" />,
    ///     regardless of <see cref="IndexType" /> chosen for the primary index - secondary indexes are built for
    ///     every document fed, so keeping their memory footprint low matters more than lookup speed here.
    /// </summary>
    private readonly IIndex[] _secondaryIndexes;

    private readonly ILogger? _logger;

    private readonly Lock _disposalLock = new();
    private int _activeReaders;
    private bool _disposeRequested;
    private bool _disposed;

    /// <summary>
    ///     Create a new empty collection store at the specified path.Before data is fed in a new collection, the directory
    ///     will contain only metadata
    /// </summary>
    /// <param name="storagePath">The root path of the <see cref="DataStore" /> containing this collection</param>
    /// <param name="numberOfKeys"></param>
    /// <param name="logger"></param>
    /// <param name="binaryFileDataSize"></param>
    /// <param name="maxDocumentsInEachFile"></param>
    /// <param name="primaryIndexType">Dictionary or Ordered</param>
    /// <param name="monitor">
    /// Receives lookup statistics. Pass the collection's shared instance so that statistics survive new
    /// versions; a private one is created if null.
    /// </param>
    public CollectionStore(string storagePath, int numberOfKeys, ILogger? logger,
        int binaryFileDataSize = Consts.DefaultBinaryFileDataSize,
        int maxDocumentsInEachFile = Consts.DefaultMaxDocumentsInOneFile, IndexType primaryIndexType = IndexType.Dictionary,
        CollectionMonitor? monitor = null)
    {
        Monitor = monitor ?? new CollectionMonitor();

        _logger = logger;

        _numberOfKeys = numberOfKeys;

        _documentHeaderSize = sizeof(int) + sizeof(int) + sizeof(long) * _numberOfKeys; // offset, length, and keys

        _binaryFileDataSize = binaryFileDataSize;

        _maxDocuments = maxDocumentsInEachFile;

        _maxDocumentDataSize = _binaryFileDataSize - _documentHeaderSize * _maxDocuments;

        if (_maxDocumentDataSize <= 0)
            throw new ArgumentException(
                $"binaryFileDataSize ({_binaryFileDataSize}) is too small to hold the header region for {_maxDocuments} documents");


        StoragePath = storagePath;

        if (Directory.Exists(StoragePath))
        {
            var files = Directory.EnumerateFiles(StoragePath, Consts.BinaryFilePattern)
                .OrderBy(name => name).ToArray();

            _logger?.LogInformation("Mapping {Count} segment files", files.Length);

            foreach (var fileName in files)
            {
                var mmFile = MemoryMappedFile.CreateFromFile(fileName, FileMode.Open);
                _views.Add(mmFile.CreateViewAccessor());
                _files.Add(mmFile);
            }

            if (_views.Count > 0) _currentWriteView = _views[^1];
        }
        else
        {
            Directory.CreateDirectory(StoragePath);
        }

        _primaryIndex = primaryIndexType switch
        {
            IndexType.Dictionary => new DictionaryIndex(),
            IndexType.Ordered => new OrderedIndex(),
            _ => throw new ArgumentOutOfRangeException(nameof(primaryIndexType), primaryIndexType, null)
        };

        _secondaryIndexes = new IIndex[Math.Max(0, _numberOfKeys - 1)];
        for (var i = 0; i < _secondaryIndexes.Length; i++)
            _secondaryIndexes[i] = new OrderedIndex();

        if (_views.Count == 0)
            CreateNewFile(1);
        else
            ReadMap();
    }


    /// <summary>
    /// Per-minute statistics of the lookups by primary key (<see cref="GetByFirstKey"/>).
    /// </summary>
    public CollectionMonitor Monitor { get; }

    internal string StoragePath { get; }

    /// <summary>
    ///     True while at least one client is actively streaming this store via <see cref="GetAllItems" />.
    ///     Used by <see cref="DataStore.DropCollection" /> to fail fast and cleanly instead of calling
    ///     <see cref="Dispose" /> (which would defer and silently finish itself off once that stream ends,
    ///     even though the drop was never actually completed).
    /// </summary>
    internal bool IsBeingStreamed
    {
        get
        {
            lock (_disposalLock)
            {
                return _activeReaders > 0;
            }
        }
    }

    #region Implementation of IDisposable

    /// <summary>
    ///     Disposes the underlying memory-mapped files - unless a streaming enumeration is currently in
    ///     progress via <see cref="AcquireStreamingReadLease" />, in which case disposal is deferred until
    ///     that stream finishes. Point lookups (<see cref="GetByFirstKey" />) are not tracked here at all -
    ///     they complete far too quickly for the superseding race this guards against to matter, and this
    ///     store is only ever reachable after being superseded through a stream that captured a reference to
    ///     it before the swap.
    /// </summary>
    public void Dispose()
    {
        lock (_disposalLock)
        {
            if (_disposed)
                return;

            if (_activeReaders > 0)
            {
                _disposeRequested = true;
                return;
            }

            DisposeCore();
        }
    }

    private void DisposeCore()
    {
        _disposed = true;

        foreach (var view in _views) view.Dispose();

        foreach (var file in _files) file.Dispose();
    }

    /// <summary>
    ///     Acquire before starting a streaming enumeration (<see cref="GetAllItems" />) and hold for its
    ///     entire duration, however long that takes. Ensures this store's memory-mapped files aren't disposed
    ///     out from under an in-progress stream if a newer version finishes feeding in the meantime. Not used
    ///     by point lookups: deliberately lock-free, since those are on the hot path for many concurrent
    ///     clients and complete far too quickly for this race to matter in practice.
    /// </summary>
    private IDisposable AcquireStreamingReadLease()
    {
        lock (_disposalLock)
        {
            if (_disposed)
                throw new ObjectDisposedException(nameof(CollectionStore),
                    "This collection version has already been disposed");

            _activeReaders++;
        }

        return new ReadLease(this);
    }

    private void ReleaseStreamingReadLease()
    {
        lock (_disposalLock)
        {
            _activeReaders--;

            if (_activeReaders == 0 && _disposeRequested && !_disposed)
                DisposeCore();
        }
    }

    private sealed class ReadLease(CollectionStore store) : IDisposable
    {
        private bool _released;

        public void Dispose()
        {
            if (_released) return;
            _released = true;
            store.ReleaseStreamingReadLease();
        }
    }

    #endregion


    /// <summary>
    ///     When a new document is saved, two blocks are written:
    ///     - a header containing the keys, and the offset
    ///     - document data as a raw byte[]
    /// </summary>
    /// <param name="documentWithKeys"></param>
    /// <returns></returns>
    /// <exception cref="NotSupportedException"></exception>
    public void StoreNewDocument(Item documentWithKeys)
    {
        if (_isReadOnly)
            throw new InvalidOperationException(
                "Cannot store new documents in a collection store that has already been sealed (fed or reopened for reads)");

        if (documentWithKeys.Data.Length > _maxDocumentDataSize)
            throw new NotSupportedException(
                $"Document size ({documentWithKeys.Data.Length} bytes) exceeds the maximum data capacity of a segment file ({_maxDocumentDataSize} bytes)");

        var tooManyDocuments = _documentsInCurrentView >= _maxDocuments;
        var tooMuchData = _firstFreeOffset + documentWithKeys.Data.Length > _binaryFileDataSize;


        if (tooMuchData && !tooManyDocuments)
            WriteEndMarker(); // an end marker is written to the current file to indicate that it contains less than _maxDocuments documents

        if (tooManyDocuments || tooMuchData) CreateNewFile(_views.Count + 1);

        var headerOffset = _documentsInCurrentView * _documentHeaderSize;

        var header = new PersistentObjectHeader
        {
            OffsetInFile = _firstFreeOffset,
            Length = documentWithKeys.Data.Length,
            IndexKeys = documentWithKeys.Keys.ToArray()
        };

        WriteBytes(headerOffset, header.ToBytes());

        WriteBytes(_firstFreeOffset, documentWithKeys.Data);

        IndexHeader(_views.Count - 1, header);

        _documentsInCurrentView++;
        _firstFreeOffset += documentWithKeys.Data.Length;

        TotalSizeInBytes += documentWithKeys.Data.Length;
    }

    /// <summary>
    ///     Writes an end marker to the current file. Useful when the file contains less than _maxDocuments documents,
    /// </summary>
    private void WriteEndMarker()
    {
        var headerOffset = _documentsInCurrentView * _documentHeaderSize;

        var header = new PersistentObjectHeader
        {
            OffsetInFile = 0,
            Length = 0, // this is an end marker, so length is 0
            IndexKeys = new long[_numberOfKeys]
        };

        WriteBytes(headerOffset, header.ToBytes());
    }


    /// <summary>
    ///     Loads a document's raw bytes for an entry found via any index (primary or secondary). Callers that
    ///     need the document's identity already have it: either they queried by primary key directly, or the
    ///     entry itself carries the primary key (see <see cref="IndexEntry.PrimaryKey" />) shared across every
    ///     index that points at this document.
    /// </summary>
    private byte[] LoadDocument(IndexEntry entry)
    {
        var view = _views[entry.FileIndex];

        var data = new byte[entry.Length];

        ReadBytes(entry.OffsetInFile, entry.Length, view, data);

        return data;
    }

    /// <summary>The index for a given key position: 0 is the primary index, 1.. are secondary indexes.</summary>
    private IIndex GetIndex(int position) => position == 0 ? _primaryIndex : _secondaryIndexes[position - 1];


    private void CreateNewFile(int index)
    {
        var extension = Consts.BinaryFilePattern.Trim('*');
        var fileName = index.ToString("D4") + extension;

        var path = Path.Combine(StoragePath, fileName);
        var newFile = MemoryMappedFile.CreateFromFile(path, FileMode.CreateNew, null, _binaryFileDataSize);

        _currentWriteView = newFile.CreateViewAccessor();
        _views.Add(_currentWriteView);
        _files.Add(newFile);

        _documentsInCurrentView = 0;

        _firstFreeOffset = _documentHeaderSize * _maxDocuments;
    }


    private void ReadMap()
    {
        var fileIndex = 0;

        _logger?.LogInformation("Reading file index for {Count} files...", _views.Count);


        foreach (var viewAccessor in _views)
        {
            ReadFileMap(viewAccessor, fileIndex);
            fileIndex++;
        }

        _logger?.LogInformation("Done reading indexes for {Count} files.", _views.Count);

        CreateIndexes();
    }

    private unsafe void ReadFileMap(MemoryMappedViewAccessor view, int fileIndex)
    {
        var buffer = new byte[_documentHeaderSize];
        var ptr = (byte*)0;

        try
        {
            view.SafeMemoryMappedViewHandle.AcquirePointer(ref ptr);

            for (var i = 0; i < _maxDocuments; i++)
            {
                Marshal.Copy(new IntPtr(ptr), buffer, 0, _documentHeaderSize);

                var header = new PersistentObjectHeader();
                header.FromBytes(buffer);

                if (header.IsEndMarker)
                    // end marker, stop reading
                    break;

                header.FileIndex = fileIndex; // enrich the header with the file index

                IndexHeader(fileIndex, header);

                TotalSizeInBytes += header.Length;

                ptr += _documentHeaderSize;
            }
        }
        finally
        {
            view.SafeMemoryMappedViewHandle.ReleasePointer();
        }
    }


    private void IndexHeader(int fileIndex, PersistentObjectHeader header)
    {
        // A single entry is shared by every index (primary and secondary) that points at this document -
        // there's nothing position-specific left to store per index, since the entry only describes where
        // the bytes live plus the document's primary key (needed so a secondary-index match can still be
        // identified without a second lookup). For now duplicated keys will be found both in the unique and
        // non-unique collections of a DictionaryIndex; at the end the duplicate keys will be removed from the
        // unique collection.
        var entry = new IndexEntry
        {
            PrimaryKey = header.IndexKeys[0],
            FileIndex = fileIndex,
            OffsetInFile = header.OffsetInFile,
            Length = header.Length
        };

        for (var position = 0; position < header.IndexKeys.Length; position++)
            GetIndex(position).Add(header.IndexKeys[position], entry);
    }


    private static unsafe void ReadBytes(int offset, int length, MemoryMappedViewAccessor view, byte[] buffer)
    {
        var ptr = (byte*)0;
        view.SafeMemoryMappedViewHandle.AcquirePointer(ref ptr);
        Marshal.Copy(IntPtr.Add(new IntPtr(ptr), offset), buffer, 0, length);
        view.SafeMemoryMappedViewHandle.ReleasePointer();
    }

    private unsafe void WriteBytes(int offset, byte[] data)
    {
        var ptr = (byte*)0;
        _currentWriteView?.SafeMemoryMappedViewHandle.AcquirePointer(ref ptr);
        Marshal.Copy(data, 0, IntPtr.Add(new IntPtr(ptr), offset), data.Length);
        _currentWriteView?.SafeMemoryMappedViewHandle.ReleasePointer();
    }


    // After the last document is written call this method to trigger index creation

    private void CreateIndexes()
    {
        _logger?.LogInformation("Post-processing index..");

        _primaryIndex.PostProcess();

        foreach (var secondaryIndex in _secondaryIndexes)
            secondaryIndex.PostProcess();

        _logger?.LogInformation("Done post-processing index");

        // From this point on the store is read-only: either freshly fed data has been indexed,
        // or an existing set of segment files has just been mapped and indexed on open.
        _isReadOnly = true;
    }

    /// <summary>
    ///     Call after the last document has been written to flush data to disk and build the index.
    ///     Once called, no more documents can be stored and the collection becomes queryable.
    /// </summary>
    public void EndOfFeed()
    {
        CreateIndexes();

        // ensure written document bytes and headers are durably persisted before this version is exposed for reads
        foreach (var view in _views) view.Flush();
    }

    public List<byte[]> GetByFirstKey(long keyValue)
    {
        var start = Stopwatch.GetTimestamp();

        if (!_isReadOnly)
            throw new InvalidOperationException(ErrorMessages.CollectionStoreNotSealed);

        var entries = _primaryIndex.Find(keyValue);

        List<byte[]> result = new(entries.Length);

        foreach (var indexEntry in entries)
            result.Add(LoadDocument(indexEntry));

        Monitor.Record(result.Count, Stopwatch.GetElapsedTime(start));

        return result;
    }

    /// <summary>
    ///     Gives the documents of a primary key to <paramref name="sink" /> as spans over the mapped file (no copy
    ///     here; valid only during the call). Lock-free like <see cref="GetByFirstKey" />.
    /// </summary>
    public int ReadByFirstKey(long keyValue, IDocumentSink sink) => ReadByKey(0, keyValue, sink);

    /// <summary>
    ///     Gives the documents whose value at the given key position (0 = primary, 1.. = secondary indexes) equals
    ///     <paramref name="keyValue" /> to <paramref name="sink" />, as <see cref="ReadByFirstKey" /> does: spans
    ///     over the mapped file, lock-free, no read lease (the sink bounds the answer: a point read, not a stream).
    /// </summary>
    public unsafe int ReadByKey(int keyPosition, long keyValue, IDocumentSink sink)
    {
        var start = Stopwatch.GetTimestamp();

        if (!_isReadOnly)
            throw new InvalidOperationException(ErrorMessages.CollectionStoreNotSealed);

        if (keyPosition < 0 || keyPosition >= 1 + _secondaryIndexes.Length)
            throw new ArgumentOutOfRangeException(nameof(keyPosition));

        var entries = GetIndex(keyPosition).Find(keyValue);

        foreach (var entry in entries)
        {
            var handle = _views[entry.FileIndex].SafeMemoryMappedViewHandle;
            byte* pointer = null;
            handle.AcquirePointer(ref pointer);
            try
            {
                sink.Add(new ReadOnlySpan<byte>(pointer + entry.OffsetInFile, entry.Length));
            }
            finally
            {
                handle.ReleasePointer();
            }
        }

        Monitor.Record(entries.Length, Stopwatch.GetElapsedTime(start));

        return entries.Length;
    }

    /// <summary>
    ///     Enumerates every document whose value at the given key position (0 = primary, 1.. = secondary
    ///     indexes, in declaration order) equals <paramref name="keyValue" />, paired with its primary key so
    ///     the caller can still identify each match. Holds a read lease for the entire enumeration (see
    ///     <see cref="AcquireStreamingReadLease" />), exactly like <see cref="GetAllItems" />, since a
    ///     secondary key match can return an unbounded number of documents to stream back.
    /// </summary>
    public IEnumerable<(long PrimaryKey, byte[] Data)> GetBySecondaryIndex(int keyPosition, long keyValue)
    {
        // Validated eagerly, on the calling thread, rather than inside the iterator below: a method
        // containing "yield return" is entirely deferred, so a throw inside it would otherwise only surface
        // once the caller starts enumerating - not when GetBySecondaryIndex is called.
        if (!_isReadOnly)
            throw new InvalidOperationException(ErrorMessages.CollectionStoreNotSealed);

        if (keyPosition < 0 || keyPosition >= 1 + _secondaryIndexes.Length)
            throw new ArgumentOutOfRangeException(nameof(keyPosition));

        return GetBySecondaryIndexCore(keyPosition, keyValue);
    }

    private IEnumerable<(long PrimaryKey, byte[] Data)> GetBySecondaryIndexCore(int keyPosition, long keyValue)
    {
        using var lease = AcquireStreamingReadLease();

        var index = GetIndex(keyPosition);

        // a span can not live across a yield: copy the matches once, at their exact count
        foreach (var entry in index.Find(keyValue).ToArray())
            yield return (entry.PrimaryKey, LoadDocument(entry));
    }

    /// <summary>
    ///     Enumerates every document currently stored, via the primary index rather than by re-parsing segment
    ///     file headers - the index already holds exactly what's needed (key, file, offset, length) once
    ///     <see cref="CreateIndexes" /> has run, so there's no reason to read the same information twice from
    ///     the mapped files. Used to stream a full copy of a collection to a client. Holds a read lease for
    ///     the entire enumeration (see <see cref="AcquireStreamingReadLease" />), however long that takes, so
    ///     this version can't be disposed out from under an in-progress stream if a newer version finishes
    ///     feeding in the meantime.
    /// </summary>
    public IEnumerable<(long PrimaryKey, byte[] Data)> GetAllItems()
    {
        // See the comment in GetBySecondaryIndex: validated eagerly rather than inside the iterator, so a
        // caller that calls this before the store is sealed gets an immediate throw, not a deferred one.
        if (!_isReadOnly)
            throw new InvalidOperationException(ErrorMessages.CollectionStoreNotSealed);

        return GetAllItemsCore();
    }

    private IEnumerable<(long PrimaryKey, byte[] Data)> GetAllItemsCore()
    {
        using var lease = AcquireStreamingReadLease();

        foreach (var (key, entry) in _primaryIndex.GetAll())
            yield return (key, LoadDocument(entry));
    }
}

/// <summary>
///     Locates one document's bytes in a segment file. A single instance is created per document
///     (see <see cref="CollectionStore.IndexHeader" />) and shared by every index - primary and secondary -
///     that points at it, since none of this is specific to which key found the document.
/// </summary>
//[StructLayout(LayoutKind.Sequential, Pack = 4)]
public class IndexEntry
{
    /// <summary>
    ///     The document's primary key, so a match found via a secondary index can still be identified without
    ///     a second lookup.
    /// </summary>
    public long PrimaryKey { get; init; }

    /// <summary>
    ///     The file containing the object
    /// </summary>
    public int FileIndex { get; init; }

    /// <summary>
    /// </summary>
    public int OffsetInFile { get; init; }

    /// <summary>
    ///     Length of the object in bytes.
    /// </summary>
    public int Length { get; init; }
}