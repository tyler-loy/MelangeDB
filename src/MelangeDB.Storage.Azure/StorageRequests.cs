using System.Diagnostics;
using Azure;
using Microsoft.Extensions.Logging;

namespace MelangeDB.Storage.Azure;

/// <summary>
/// How both Azure drivers make a request: retried on a transient failure until a deadline, each
/// attempt with a time limit of its own, measured on the driver's metrics. What is transient is the
/// same for blobs and files: the services share their transport and their status codes.
/// </summary>
internal sealed partial class StorageRequests
{
    private static readonly TimeSpan BulkDeadline = TimeSpan.FromMinutes(10);
    private readonly ILogger _logger;

    /// <param name="storage">The storage as messages name it: "Azure Blob storage", "Azure Files".</param>
    /// <param name="deadline">How long a request is retried before it fails: <c>Cluster:FailureTimeoutMs</c>.</param>
    public StorageRequests(string storage, TimeSpan deadline, ILogger logger)
    {
        Storage = storage;
        Deadline = deadline;
        _logger = logger;
    }

    public string Storage { get; }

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
        exception is RequestFailedException or global::Azure.Identity.AuthenticationFailedException;

    /// <summary>The service's error code for a full share: a create or a resize past the provisioned size.</summary>
    public const string ShareFull = "ShareSizeLimitReached";

    /// <summary>
    /// What the service said, for a message: <c> (403 ShareSizeLimitReached)</c>, <c> (503 ServerBusy)</c>,
    /// or <c> (the credential was refused)</c>; empty for anything else. Nodes log the message of the
    /// exception they get, not its inner exceptions, so the cause has to be in it.
    /// </summary>
    public static string Describe(Exception? exception) => exception switch
    {
        RequestFailedException { ErrorCode: { Length: > 0 } code } failed => $" ({failed.Status} {code})",
        RequestFailedException failed => $" ({failed.Status})",
        global::Azure.Identity.AuthenticationFailedException => " (the credential was refused)",
        AggregateException { InnerExceptions.Count: > 0 } aggregate => Describe(aggregate.InnerExceptions[0]),
        _ => "",
    };

    /// <summary>Whether the service refused because the share is at its provisioned size.</summary>
    public static bool IsShareFull(Exception? exception) => exception switch
    {
        RequestFailedException failed => failed.ErrorCode == ShareFull,
        AggregateException aggregate => aggregate.InnerExceptions.Any(IsShareFull),
        Core.ShardStorageUnavailableException unavailable => IsShareFull(unavailable.InnerException),
        _ => false,
    };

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
            AzureStorageMetrics.GaveUp(operation);
            throw new Core.ShardStorageUnavailableException(
                $"{Storage} did not {operation} within {deadline.TotalMilliseconds:F0}ms{Describe(failure)}.", failure);
        }

        AzureStorageMetrics.Retried(operation);
        LogRetrying(_logger, Storage, operation, failure.Message);
        Thread.Sleep(backoff < remaining ? backoff : remaining);
        backoff = TimeSpan.FromTicks(Math.Min(backoff.Ticks * 2, TimeSpan.FromSeconds(1).Ticks));
    }

    [LoggerMessage(EventId = 1901, EventName = "ShardStorageRetrying", Level = LogLevel.Debug,
        Message = "{Storage} failed to {Operation} and is retried: {Reason}")]
    private static partial void LogRetrying(ILogger logger, string storage, string operation, string reason);
}
