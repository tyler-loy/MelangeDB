using Azure;
using Azure.Core;
using Azure.Core.Pipeline;

namespace MelangeDB.Storage.AzureBlob.Tests;

/// <summary>What a request to the storage is, as a test names it.</summary>
public enum StorageCall
{
    Append,
    Create,
    WriteBlob,
    Seal,
    Read,
    Delete,
    Other,
}

/// <summary>What happens to one request.</summary>
public enum Fault
{
    None,

    /// <summary>The service answers 503 without doing anything.</summary>
    Busy,

    /// <summary>The connection drops before the request arrives.</summary>
    Dropped,

    /// <summary>The request arrives and is applied, and the answer is lost.</summary>
    LostReply,

    /// <summary>No answer until the caller gives up.</summary>
    Hang,

    /// <summary>The service turns the request down for good, as for a credential it does not accept.</summary>
    Refused,
}

/// <summary>
/// Sits between the SDK and the network, under every client a test creates. It does two things:
/// injects the faults a test asks for, and checks the one rule the fence cannot survive breaking,
/// that <b>no request creates or replaces a blob without a condition</b>.
/// </summary>
public sealed class FaultPolicy : HttpPipelinePolicy
{
    private readonly Lock _lock = new();
    private readonly List<string> _unconditional = [];
    private int _creates;

    /// <summary>Told of every request before anything happens to it.</summary>
    public Action<StorageCall, Request>? Seen { get; set; }

    /// <summary>Chooses the fault for a request; none by default.</summary>
    public Func<StorageCall, Request, Fault>? Decide { get; set; }

    /// <summary>Requests that would replace whatever is there, as found; a correct driver has none.</summary>
    public IReadOnlyList<string> Unconditional
    {
        get
        {
            lock (_lock)
            {
                return [.. _unconditional];
            }
        }
    }

    /// <summary>Blob creations and replacements seen, so a test knows the check ran.</summary>
    public int Creates => Volatile.Read(ref _creates);

    public static StorageCall Classify(Request request)
    {
        var query = request.Uri.Query;
        var method = request.Method;
        if (method == RequestMethod.Get || method == RequestMethod.Head)
            return StorageCall.Read;
        if (method == RequestMethod.Delete)
            return StorageCall.Delete;
        if (method != RequestMethod.Put || query.Contains("restype=container", StringComparison.Ordinal))
            return StorageCall.Other;
        if (query.Contains("comp=appendblock", StringComparison.Ordinal))
            return StorageCall.Append;
        if (query.Contains("comp=seal", StringComparison.Ordinal))
            return StorageCall.Seal;
        if (query.Contains("comp=blocklist", StringComparison.Ordinal))
            return StorageCall.WriteBlob;
        if (query.Contains("comp=", StringComparison.Ordinal))
            return StorageCall.Other; // Put Block: uncommitted, replaces nothing until the block list.
        return request.Headers.TryGetValue("x-ms-blob-type", out var type) && type == "AppendBlob" ? StorageCall.Create : StorageCall.WriteBlob;
    }

    public override void Process(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
    {
        var request = message.Request;
        var call = Classify(request);
        Check(call, request);
        Seen?.Invoke(call, request);
        switch (Decide?.Invoke(call, request) ?? Fault.None)
        {
            case Fault.Busy:
                throw new RequestFailedException(503, "The server is busy (injected).", "ServerBusy", null);
            case Fault.Refused:
                throw new RequestFailedException(403, "Not authorized (injected).", "AuthorizationFailure", null);
            case Fault.Dropped:
                throw new IOException("The connection was dropped before the request (injected).");
            case Fault.LostReply:
                ProcessNext(message, pipeline);
                throw new IOException($"The reply to a {call} was lost (injected).");
            case Fault.Hang:
                message.CancellationToken.WaitHandle.WaitOne(TimeSpan.FromSeconds(60));
                message.CancellationToken.ThrowIfCancellationRequested();
                throw new IOException("The request hung (injected).");
            default:
                ProcessNext(message, pipeline);
                return;
        }
    }

    public override ValueTask ProcessAsync(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline) =>
        throw new NotSupportedException("The driver uses the synchronous client.");

    private void Check(StorageCall call, Request request)
    {
        // A create (an append blob, or a block blob written whole or by block list) replaces what is
        // there, sealed or not, unless conditional.
        if (call is not (StorageCall.Create or StorageCall.WriteBlob))
            return;
        Interlocked.Increment(ref _creates);
        var ifNoneMatch = request.Headers.TryGetValue("If-None-Match", out var none) && none == "*";
        var ifMatch = request.Headers.TryGetValue("If-Match", out var match) && match is not (null or "*");
        if (ifNoneMatch || (call == StorageCall.WriteBlob && ifMatch))
            return;
        var description = $"{request.Method} {request.Uri.Path}{request.Uri.Query}";
        lock (_lock)
        {
            _unconditional.Add(description);
        }

        throw new InvalidOperationException($"An unconditional create: {description}");
    }
}
