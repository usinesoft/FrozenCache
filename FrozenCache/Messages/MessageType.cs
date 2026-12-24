namespace Messages;

public enum MessageType
{
    Ping = 1,
    BeginFeedRequest = 2,
    FeedItem = 3,
    CreateCollectionRequest = 5,
    StatusResponse = 6,
    QueryByPrimaryKeyRequest = 7,
    QueryResponse = 8,
    DropCollectionRequest = 9,
    GetCollectionsDescriptionRequest = 10,
    CollectionsDescription = 11,
    StreamAllDataRequest = 12,
    StreamBySecondaryIndexRequest = 13,

    /// <summary>Opens a multiplexed connection: see <see cref="Multiplexing" />.</summary>
    Multiplex = 14,

    /// <summary>
    ///     Multiplexed connections only: the documents whose value at a named index equals a key, in one
    ///     <see cref="QueryResponse" />. Body: MessagePack [collection name, index name, key value]. A server that
    ///     does not serve it, or an answer over <see cref="Multiplexing.MaxAnswerBody" />, gets a failed
    ///     <see cref="StatusResponse" />: the client then streams the documents (<see cref="StreamBySecondaryIndexRequest" />).
    /// </summary>
    QueryBySecondaryIndexRequest = 15
}