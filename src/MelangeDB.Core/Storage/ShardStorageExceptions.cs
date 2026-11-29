namespace MelangeDB.Core;

/// <summary>
/// The shard has a new owner: the storage refused this one's write. Nothing this owner does with
/// the shard succeeds from here on. <b>Unstable before 1.0.</b>
/// </summary>
public sealed class ShardStorageFencedException : InvalidOperationException
{
    public ShardStorageFencedException(string message)
        : base(message)
    {
    }

    public ShardStorageFencedException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}

/// <summary>
/// The shard storage did not answer within the deadline. Whether the last write arrived is unknown;
/// reopening the shard is what finds out. <b>Unstable before 1.0.</b>
/// </summary>
public sealed class ShardStorageUnavailableException : IOException
{
    public ShardStorageUnavailableException(string message)
        : base(message)
    {
    }

    public ShardStorageUnavailableException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}
