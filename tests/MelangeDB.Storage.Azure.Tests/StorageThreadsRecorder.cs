using System.Collections.Concurrent;
using System.Runtime.ExceptionServices;

namespace MelangeDB.Storage.Azure.Tests;

/// <summary>
/// Records the thread of every request a driver makes, for the phase-40 rule that no request of the
/// drivers' own work runs on a .NET thread-pool thread: a test drives the driver from a thread of its
/// own (<see cref="OnCallerThread"/>), so a request on a pool thread can only come from the driver
/// itself queueing work to the pool.
/// </summary>
internal sealed class StorageThreadsRecorder
{
    /// <summary>The name of the thread a test drives the driver from: a shard node's caller.</summary>
    public const string CallerThreadName = "test caller";

    private readonly ConcurrentQueue<Request> _requests = new();

    /// <summary>What the test is doing, recorded with each request.</summary>
    public volatile string Phase = "";

    public IReadOnlyList<Request> Requests => [.. _requests];

    public void Record(string kind, string path) =>
        _requests.Enqueue(new Request(kind, path, Phase, Thread.CurrentThread.IsThreadPoolThread, Thread.CurrentThread.Name ?? ""));

    /// <summary>Runs <paramref name="body"/> on a thread that is not the pool's, named <see cref="CallerThreadName"/>, and rethrows what it threw.</summary>
    public static void OnCallerThread(Action body)
    {
        ExceptionDispatchInfo? failure = null;
        var thread = new Thread(() =>
        {
            try
            {
                body();
            }
            catch (Exception exception)
            {
                failure = ExceptionDispatchInfo.Capture(exception);
            }
        }) { Name = CallerThreadName, IsBackground = true };
        thread.Start();
        thread.Join();
        failure?.Throw();
    }

    /// <summary>Waits until a request matching <paramref name="match"/> was made; false after <paramref name="timeout"/>.</summary>
    public bool WaitFor(Func<Request, bool> match, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            if (_requests.Any(match))
                return true;
            Thread.Sleep(10);
        }

        return _requests.Any(match);
    }

    /// <summary>One request: what it was, on what path, in which phase, and on which thread.</summary>
    internal sealed record Request(string Kind, string Path, string Phase, bool OnPool, string Thread)
    {
        public bool OnCaller => Thread == CallerThreadName;

        public bool OnStorageThread(string storage) => Thread.StartsWith($"MelangeDB {storage} storage I/O ", StringComparison.Ordinal);

        public override string ToString() => $"{Phase}: {Kind} '{Path}' on {(OnPool ? "a pool thread" : $"'{Thread}'")}";
    }
}
