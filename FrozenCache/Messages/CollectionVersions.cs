using MessagePack;

namespace Messages;

[MessagePackObject]
public class CollectionsDescription:IMessage
{
    [Key(0)]
    public CollectionInformation[] Collections{ get; set; } = [];

    [IgnoreMember]
    public MessageType Type => MessageType.CollectionsDescription;
}

[MessagePackObject]
public class CollectionInformation
{
    [Key(0)]
    public int Count { get; set; }

    [Key(1)]
    public long SizeInBytes { get; set; }

    [IgnoreMember]
    public double AvgObjectSize => Count == 0 ? 0 : (double)SizeInBytes / Count;

    [Key(2)]
    public string LastVersion { get; set; } = string.Empty;

    [Key(3)]
    public string[] Keys { get; set; } = [];

    [Key(4)]
    public int SegmentFileSize { get; set; }
    
    [Key(5)]
    public int MaxObjectsPerSegment { get; set; }

    [Key(6)]
    public string Name { get; set; } = string.Empty;

}