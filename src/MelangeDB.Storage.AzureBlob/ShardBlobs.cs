using System.Diagnostics;
using Azure;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using Azure.Storage.Blobs.Specialized;
using Microsoft.Extensions.Logging;

namespace MelangeDB.Storage.AzureBlob;

/// <summary>
/// The container, reached one way: every request is retried on a transient failure until a deadline,
/// and <b>every create is conditional</b>. Creating a blob that exists replaces it, and over a sealed
/// append blob leaves it empty and unsealed, undoing the fence; so no method here creates without
/// <c>If-None-Match: *</c> or replaces without <c>If-Match</c>.
/// </summary>
internal sealed partial class ShardBlobs
{
    private static readonly TimeSpan BulkDeadline = TimeSpan.FromMinutes(10);
    private readonly ILogger _logger;

    public ShardBlobs(BlobContainerClient container, TimeSpan deadline, ILogger logger)
    {
        Container = container;
        Deadline = deadline;
        _logger = logger;
    }

    public BlobContainerClient Container { get; }

    /// <summary>How long a request is retried before it fails: <c>Cluster:FailureTimeoutMs</c>.</summary>
    public TimeSpan Deadline { get; }

    public static bool IsTransient(Exception exception) => exception switch
    {
        RequestFailedException failed => failed.Status is 0 or 408 or 429 or 500 or 502 or 503 or 504,
        AggregateException aggregate => aggregate.InnerExceptions.All(IsTransient),
        OperationCanceledException or HttpRequestException => true,
        Core.ShardStorageUnavailableException => false,
        IOException => true,
        _ => false,
    };

    /// <summary>The service, or the credential, turning a request down in a way retrying will not change.</summary>
    public static bool IsRefusal(Exception exception) =>
        exception is RequestFailedException or Azure.Identity.AuthenticationFailedException;

    public static bool IsConflict(RequestFailedException failed) =>
        failed.ErrorCode == BlobErrorCode.BlobAlreadyExists || failed.ErrorCode == BlobErrorCode.ConditionNotMet;

    /// <summary>One attempt's time limit: half the deadline, so a request that hangs is retried once at least.</summary>
    public TimeSpan AttemptTimeout(TimeSpan remaining)
    {
        var attempt = TimeSpan.FromTicks(Math.Max(Deadline.Ticks / 2, TimeSpan.FromMilliseconds(250).Ticks));
        return remaining < attempt ? TimeSpan.FromTicks(Math.Max(remaining.Ticks, TimeSpan.FromMilliseconds(250).Ticks)) : attempt;
    }

    /// <summary>
    /// Runs a request until it succeeds, fails for a reason retrying will not change (which throws
    /// as the service reported it), or the deadline passes. The request must be safe to repeat.
    /// </summary>
    public T Run<T>(string operation, Func<CancellationToken, T> request) => Run(operation, request, Deadline, perAttempt: true);

    /// <summary><see cref="Run{T}(string, Func{CancellationToken, T})"/> for a transfer whose length depends on the shard's size.</summary>
    public T RunBulk<T>(string operation, Func<CancellationToken, T> request) => Run(operation, request, BulkDeadline, perAttempt: false);

    private T Run<T>(string operation, Func<CancellationToken, T> request, TimeSpan deadline, bool perAttempt)
    {
        var started = Stopwatch.GetTimestamp();
        var backoff = TimeSpan.FromMilliseconds(20);
        while (true)
        {
            var remaining = deadline - Stopwatch.GetElapsedTime(started);
            using var timeout = new CancellationTokenSource(perAttempt ? AttemptTimeout(remaining) : remaining > TimeSpan.Zero ? remaining : TimeSpan.FromMilliseconds(250));
            try
            {
                return request(timeout.Token);
            }
            catch (Exception exception) when (IsTransient(exception))
            {
                Backoff(operation, exception, started, deadline, ref backoff);
            }
        }
    }

    /// <summary>Waits before a retry, or throws when the deadline has passed.</summary>
    public void Backoff(string operation, Exception failure, long started, TimeSpan deadline, ref TimeSpan backoff)
    {
        var remaining = deadline - Stopwatch.GetElapsedTime(started);
        if (remaining <= TimeSpan.Zero)
        {
            AzureBlobMetrics.GaveUp(operation);
            throw new Core.ShardStorageUnavailableException(
                $"Azure Blob storage did not {operation} within {deadline.TotalMilliseconds:F0}ms.", failure);
        }

        AzureBlobMetrics.Retried(operation);
        LogRetrying(_logger, operation, failure.Message);
        Thread.Sleep(backoff < remaining ? backoff : remaining);
        backoff = TimeSpan.FromTicks(Math.Min(backoff.Ticks * 2, TimeSpan.FromSeconds(1).Ticks));
    }

    /// <summary>The blob's content and ETag, or null when it does not exist.</summary>
    public (byte[] Content, ETag ETag)? TryRead(string name)
    {
        try
        {
            var result = Run($"read '{name}'", ct => Container.GetBlobClient(name).DownloadContent(ct).Value);
            return (result.Content.ToArray(), result.Details.ETag);
        }
        catch (RequestFailedException failed) when (failed.Status == 404)
        {
            return null;
        }
    }

    /// <summary>
    /// Creates a block blob that does not exist (<paramref name="ifMatch"/> null) or replaces the
    /// version named. Null on a conflict, unless the blob already holds exactly this content: an
    /// earlier attempt whose answer was lost, after which there is nothing left to do.
    /// </summary>
    public ETag? TryWrite(string name, byte[] content, ETag? ifMatch)
    {
        var conditions = ifMatch is { } tag
            ? new BlobRequestConditions { IfMatch = tag }
            : new BlobRequestConditions { IfNoneMatch = ETag.All };
        try
        {
            return Run($"write '{name}'", ct => Container.GetBlobClient(name)
                .Upload(BinaryData.FromBytes(content), new BlobUploadOptions { Conditions = conditions }, ct).Value.ETag);
        }
        catch (RequestFailedException failed) when (IsConflict(failed) || failed.Status == 404)
        {
            return TryRead(name) is { } stored && stored.Content.AsSpan().SequenceEqual(content) ? stored.ETag : null;
        }
    }

    /// <summary>
    /// Uploads a file as a new block blob. A blob already there is this upload's own earlier attempt:
    /// the names are unique to one incarnation.
    /// </summary>
    public void UploadNew(string name, string path)
    {
        try
        {
            RunBulk($"upload '{name}'", ct =>
            {
                using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
                return Container.GetBlobClient(name).Upload(
                    stream, new BlobUploadOptions { Conditions = new BlobRequestConditions { IfNoneMatch = ETag.All } }, ct);
            });
        }
        catch (RequestFailedException failed) when (IsConflict(failed))
        {
        }
    }

    /// <summary>
    /// Creates an empty append blob under a name no other incarnation uses. Finding it there means
    /// an earlier attempt of this one arrived, and since nothing is appended before the create
    /// returns, it is still empty.
    /// </summary>
    public void CreateOwnAppendBlob(string name)
    {
        try
        {
            Run($"create '{name}'", ct => Container.GetAppendBlobClient(name)
                .Create(new AppendBlobCreateOptions { Conditions = new AppendBlobRequestConditions { IfNoneMatch = ETag.All } }, ct));
        }
        catch (RequestFailedException failed) when (IsConflict(failed))
        {
        }
    }

    /// <summary>Seals an append blob, so that no append to it is accepted again. False when it does not exist. Idempotent.</summary>
    public bool TrySeal(string name)
    {
        try
        {
            Run($"seal '{name}'", ct => Container.GetAppendBlobClient(name).Seal(cancellationToken: ct));
            return true;
        }
        catch (RequestFailedException failed) when (failed.Status == 404)
        {
            return false;
        }
    }

    /// <summary>
    /// Downloads a blob to a local file, replacing it. False when the blob does not exist. For a
    /// sealed segment or a snapshot, whose length no longer changes.
    /// </summary>
    public bool TryDownload(string name, string path)
    {
        var blob = Container.GetBlobClient(name);
        try
        {
            // The SDK's partitioned download of an empty blob takes two requests, the first of them
            // refused, so an empty one is not downloaded at all.
            if (Run($"read '{name}'", ct => blob.GetProperties(cancellationToken: ct).Value.ContentLength) == 0)
                File.WriteAllBytes(path, []);
            else
                RunBulk($"download '{name}'", ct => blob.DownloadTo(path, ct));
            return true;
        }
        catch (RequestFailedException failed) when (failed.Status == 404)
        {
            return false;
        }
    }

    /// <summary>The length of a blob, or null when it does not exist.</summary>
    public long? TryLength(string name)
    {
        try
        {
            return Run($"read '{name}'", ct => Container.GetBlobClient(name).GetProperties(cancellationToken: ct).Value.ContentLength);
        }
        catch (RequestFailedException failed) when (failed.Status == 404)
        {
            return null;
        }
    }

    /// <summary>
    /// Writes bytes <c>[from, to)</c> of a blob to a local file, replacing it. False when the blob
    /// does not exist. The range must lie within the blob's length: what is already there in an
    /// append blob does not change, so a range of a blob still being appended to can be read.
    /// </summary>
    public bool TryDownloadRange(string name, long from, long to, string path)
    {
        try
        {
            RunBulk($"download '{name}'", ct =>
            {
                using var content = Container.GetBlobClient(name)
                    .DownloadStreaming(new BlobDownloadOptions { Range = new HttpRange(from, to - from) }, ct).Value.Content;
                using var file = new FileStream(path, FileMode.Create, FileAccess.Write, FileShare.None);
                content.CopyTo(file);
                return file.Length;
            });
            return true;
        }
        catch (RequestFailedException failed) when (failed.Status == 404)
        {
            return false;
        }
    }

    public void TryDelete(string name)
    {
        try
        {
            Run($"delete '{name}'", ct => Container.GetBlobClient(name).DeleteIfExists(cancellationToken: ct).Value);
        }
        catch (Exception exception) when (exception is RequestFailedException or IOException)
        {
            // Litter: nothing names it any more.
            LogCleanupFailed(_logger, name, exception.Message);
        }
    }

    public List<string> List(string prefix) =>
        RunBulk($"list '{prefix}'", ct => Container
            .GetBlobs(BlobTraits.None, BlobStates.None, prefix, ct)
            .Select(static blob => blob.Name)
            .ToList());

    [LoggerMessage(EventId = 1901, EventName = "ShardStorageRetrying", Level = LogLevel.Debug,
        Message = "Azure Blob storage failed to {Operation} and is retried: {Reason}")]
    private static partial void LogRetrying(ILogger logger, string operation, string reason);

    [LoggerMessage(EventId = 1905, EventName = "ShardStorageCleanupFailed", Level = LogLevel.Debug,
        Message = "The blob '{Name}', which nothing names any more, could not be deleted and is left behind: {Reason}")]
    private static partial void LogCleanupFailed(ILogger logger, string name, string reason);
}
