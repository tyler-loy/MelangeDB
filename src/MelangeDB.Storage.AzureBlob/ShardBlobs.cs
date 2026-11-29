using System.Buffers;
using System.Diagnostics;
using System.Runtime.ExceptionServices;
using Azure;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using Azure.Storage.Blobs.Specialized;
using Microsoft.Extensions.Logging;
using Microsoft.Win32.SafeHandles;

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

    /// <summary>
    /// A download is fetched as ranges of this size, <see cref="DownloadConcurrency"/> at a time. The
    /// SDK's synchronous download fetches its parts one after another, which measured about 45 MB/s
    /// from a VM in the account's region, against 145 to 273 MB/s for parallel ranges.
    /// </summary>
    internal const int DownloadRangeBytes = 8 << 20;

    internal const int DownloadConcurrency = 8;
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

    /// <summary>
    /// Appends <paramref name="count"/> bytes to an append blob at <paramref name="position"/>, and
    /// nowhere else, retried until the deadline. The condition makes a retry safe: one whose earlier
    /// try arrived is refused, and the blob is then checked to hold exactly these bytes there.
    /// </summary>
    /// <exception cref="IOException">The blob holds something else at that position.</exception>
    public void AppendAt(string name, long position, byte[] buffer, int count)
    {
        var blob = Container.GetAppendBlobClient(name);
        try
        {
            Run($"append to '{name}'", ct => blob.AppendBlock(
                new MemoryStream(buffer, 0, count, writable: false),
                new AppendBlobAppendBlockOptions { Conditions = new AppendBlobRequestConditions { IfAppendPositionEqual = position } },
                ct).Value);
        }
        catch (RequestFailedException failed) when (failed.ErrorCode == BlobErrorCode.AppendPositionConditionNotMet)
        {
            if (!Landed(blob, position, buffer, count))
                throw new IOException($"'{name}' holds something else at position {position}.", failed);
        }
    }

    /// <summary>Whether an append whose answer was lost is what the blob holds at <paramref name="position"/>, and nothing after it.</summary>
    public bool Landed(AppendBlobClient blob, long position, byte[] buffer, int count)
    {
        var length = Run($"read '{blob.Name}'", ct => blob.GetProperties(cancellationToken: ct).Value.ContentLength);
        if (length != position + count)
            return false;
        var content = Run(
            $"read '{blob.Name}'",
            ct => blob.DownloadContent(new BlobDownloadOptions { Range = new HttpRange(position, count) }, ct).Value.Content);
        return content.ToMemory().Span.SequenceEqual(buffer.AsSpan(0, count));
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
            // Sealed, so the length read here is final. A range request on an empty blob is refused,
            // so an empty one is not downloaded at all.
            var length = Run($"read '{name}'", ct => blob.GetProperties(cancellationToken: ct).Value.ContentLength);
            if (length == 0)
                File.WriteAllBytes(path, []);
            else
                RunBulk($"download '{name}'", ct => DownloadRanges(blob, 0, length, path, ct));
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
            RunBulk($"download '{name}'", ct => DownloadRanges(Container.GetBlobClient(name), from, to, path, ct));
            return true;
        }
        catch (RequestFailedException failed) when (failed.Status == 404)
        {
            return false;
        }
    }

    /// <summary>
    /// Writes bytes <c>[from, to)</c> of a blob to a new local file, fetching up to
    /// <see cref="DownloadConcurrency"/> ranges at once on the synchronous client, as every other
    /// request is made. A failed range fails the whole download, which the caller retries from the
    /// start.
    /// </summary>
    private static long DownloadRanges(BlobClient blob, long from, long to, string path, CancellationToken ct)
    {
        var length = to - from;
        using var file = File.OpenHandle(path, FileMode.Create, FileAccess.Write, FileShare.None);
        if (length <= 0)
            return 0;
        var ranges = (int)((length + DownloadRangeBytes - 1) / DownloadRangeBytes);
        var options = new ParallelOptions { MaxDegreeOfParallelism = DownloadConcurrency, CancellationToken = ct };
        try
        {
            Parallel.For(0, ranges, options, index => DownloadRange(blob, from, length, index, file, ct));
        }
        catch (AggregateException failed)
        {
            // As a single request would fail: a missing blob or a refusal must reach the callers that
            // look for them, so the first failure retrying will not change comes first.
            ExceptionDispatchInfo.Capture(failed.InnerExceptions.FirstOrDefault(static e => !IsTransient(e)) ?? failed.InnerExceptions[0]).Throw();
        }

        return length;
    }

    private static void DownloadRange(BlobClient blob, long from, long length, int index, SafeFileHandle file, CancellationToken ct)
    {
        var offset = (long)index * DownloadRangeBytes;
        var count = Math.Min(DownloadRangeBytes, length - offset);
        using var content = blob.DownloadStreaming(new BlobDownloadOptions { Range = new HttpRange(from + offset, count) }, ct).Value.Content;
        var buffer = ArrayPool<byte>.Shared.Rent(81_920);
        try
        {
            var written = 0L;
            int read;
            while ((read = content.Read(buffer)) > 0)
            {
                RandomAccess.Write(file, buffer.AsSpan(0, read), offset + written);
                written += read;
            }

            if (written != count)
                throw new IOException($"A range of '{blob.Name}' ended after {written} of {count} bytes.");
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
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

    /// <summary>
    /// Deletes a blob only while it is the version named. False when it has changed. A blob already
    /// gone counts as deleted: it is what a retry finds after a delete whose answer was lost.
    /// </summary>
    public bool TryDeleteIf(string name, ETag ifMatch)
    {
        try
        {
            Run($"delete '{name}'", ct => Container.GetBlobClient(name)
                .Delete(conditions: new BlobRequestConditions { IfMatch = ifMatch }, cancellationToken: ct));
            return true;
        }
        catch (RequestFailedException failed) when (failed.Status == 404)
        {
            return true;
        }
        catch (RequestFailedException failed) when (failed.Status == 412)
        {
            return false;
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
