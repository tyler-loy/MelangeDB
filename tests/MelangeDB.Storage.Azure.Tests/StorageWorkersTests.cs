using System.Collections.Concurrent;
using Xunit;

namespace MelangeDB.Storage.Azure.Tests;

/// <summary>The storage's own threads (road-to-0.6 phase 40): bounded, idle when idle, never the pool's, and urgent work never stuck behind the rest.</summary>
public sealed class StorageWorkersTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10 * AzureCluster.TimeScale);

    [Fact]
    public void Work_runs_on_threads_of_its_own_up_to_the_bound_and_they_end_when_idle()
    {
        var workers = new StorageWorkers("Test", threads: 4, idleTimeout: TimeSpan.FromMilliseconds(100));
        var running = 0;
        var most = 0;
        var onPool = 0;
        using var release = new ManualResetEventSlim();
        var tasks = Enumerable.Range(0, 20).Select(_ => workers.Run(
            () =>
            {
                var now = Interlocked.Increment(ref running);
                InterlockedMax(ref most, now);
                if (Thread.CurrentThread.IsThreadPoolThread)
                    Interlocked.Increment(ref onPool);
                Hold(release);
                Interlocked.Decrement(ref running);
            },
            workers.Urgent)).ToArray();

        Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref running) == 4, Timeout));
        Thread.Sleep(50);
        Assert.Equal(4, Volatile.Read(ref running)); // The rest wait for a thread; none is added.
        release.Set();
        Assert.True(Done(tasks));
        Assert.Equal(4, most);
        Assert.Equal(0, onPool);
        Assert.Equal(4, workers.Started);
        Assert.True(SpinWait.SpinUntil(() => workers.Threads == 0, Timeout), "Idle threads did not end.");

        // And start again for new work.
        Assert.True(Done(workers.Run(static () => { }, workers.Background)));
    }

    [Fact]
    public void Urgent_work_runs_while_the_other_lanes_hold_every_thread_they_may()
    {
        var workers = new StorageWorkers("Test", threads: 8);
        using var release = new ManualResetEventSlim();
        var started = 0;
        var refreshes = 0;
        var blocked = new List<Task>();
        for (var i = 0; i < 20; i++)
        {
            blocked.Add(workers.Run(() => { Interlocked.Increment(ref started); Hold(release); }, workers.Background));
            blocked.Add(workers.Run(() => { Interlocked.Increment(ref refreshes); Hold(release); }, workers.Refresh));
        }

        try
        {
            // Seven of eight threads at most for the background and refresh lanes, refreshes at most four.
            Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref started) + Volatile.Read(ref refreshes) == 7, Timeout));
            Thread.Sleep(50);
            Assert.Equal(7, Volatile.Read(ref started) + Volatile.Read(ref refreshes));
            Assert.True(Volatile.Read(ref refreshes) <= 4);

            Assert.True(Done(workers.Run(static () => { }, workers.Urgent)), "Urgent work waited behind the other lanes.");
        }
        finally
        {
            release.Set();
        }

        Assert.True(Done([.. blocked]));
    }

    [Fact]
    public void A_fan_out_runs_every_index_once_and_never_waits_for_a_helper_that_has_not_started()
    {
        var workers = new StorageWorkers("Test", threads: 2);
        using var release = new ManualResetEventSlim();

        // Every thread busy: the caller does every index itself.
        var busy = Enumerable.Range(0, 2).Select(_ => workers.Run(() => Hold(release), workers.Urgent)).ToArray();
        Assert.True(SpinWait.SpinUntil(() => workers.Threads == 2, Timeout));
        var seen = new ConcurrentBag<int>();
        var caller = Environment.CurrentManagedThreadId;
        var threads = new ConcurrentBag<int>();
        workers.ForEach(50, 8, index =>
        {
            seen.Add(index);
            threads.Add(Environment.CurrentManagedThreadId);
        });
        Assert.Equal(Enumerable.Range(0, 50), seen.Order());
        Assert.All(threads, thread => Assert.Equal(caller, thread));
        release.Set();
        Assert.True(Done(busy));

        // Free threads: helpers join in, on the storage's threads only.
        var onPool = 0;
        var at = 0;
        var most = 0;
        seen.Clear();
        workers.ForEach(50, 8, index =>
        {
            InterlockedMax(ref most, Interlocked.Increment(ref at));
            if (Thread.CurrentThread.IsThreadPoolThread && Environment.CurrentManagedThreadId != caller)
                Interlocked.Increment(ref onPool);
            Thread.Sleep(2);
            seen.Add(index);
            Interlocked.Decrement(ref at);
        });
        Assert.Equal(Enumerable.Range(0, 50), seen.Order());
        Assert.Equal(0, onPool);
        Assert.True(most <= 3, $"{most} at once with two threads and the caller.");
    }

    [Fact]
    public void A_fan_out_stops_at_a_failure_and_throws_every_failure_together()
    {
        var workers = new StorageWorkers("Test", threads: 4);
        var taken = 0;
        var failed = Assert.Throws<AggregateException>(() => workers.ForEach(1000, 4, index =>
        {
            Interlocked.Increment(ref taken);
            if (index == 3)
                throw new IOException("injected");
            Thread.Sleep(1);
        }));
        Assert.Contains(failed.InnerExceptions, static e => e is IOException { Message: "injected" });
        Assert.True(Volatile.Read(ref taken) < 1000, "Indices were taken after the failure.");
    }

    [Fact]
    public void Periodic_work_runs_on_the_storage_threads_skips_a_tick_still_running_and_stops()
    {
        var workers = new StorageWorkers("Test", threads: 4);
        var ticks = 0;
        var running = 0;
        var overlapped = 0;
        var onPool = 0;
        using var inside = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var periodic = workers.Every(TimeSpan.FromMilliseconds(10), () =>
        {
            if (Interlocked.Increment(ref running) > 1)
                Interlocked.Increment(ref overlapped);
            if (Thread.CurrentThread.IsThreadPoolThread)
                Interlocked.Increment(ref onPool);
            if (Interlocked.Increment(ref ticks) == 3)
            {
                inside.Set();
                Hold(release);
            }

            Interlocked.Decrement(ref running);
        });

        Assert.True(inside.Wait(Timeout, TestContext.Current.CancellationToken));
        Thread.Sleep(100); // Ten periods with the third tick still running: all skipped.
        Assert.Equal(3, Volatile.Read(ref ticks));

        // A stop waits for the running tick, up to its bound.
        Assert.False(periodic.Stop(TimeSpan.FromMilliseconds(50)));
        release.Set();
        Assert.True(periodic.Stop(Timeout));
        var stopped = Volatile.Read(ref ticks);
        Thread.Sleep(100);
        Assert.Equal(stopped, Volatile.Read(ref ticks));
        Assert.Equal(0, overlapped);
        Assert.Equal(0, onPool);
    }

    /// <summary>Holds a worker until the test lets it go, or the timeout passes.</summary>
    private static void Hold(ManualResetEventSlim gate) => gate.Wait(Timeout);

    /// <summary>Whether every task finished within the timeout.</summary>
    private static bool Done(params Task[] tasks) => Task.WaitAll(tasks, Timeout);

    private static void InterlockedMax(ref int target, int value)
    {
        int seen;
        while (value > (seen = Volatile.Read(ref target)) && Interlocked.CompareExchange(ref target, value, seen) != seen)
        {
        }
    }
}
