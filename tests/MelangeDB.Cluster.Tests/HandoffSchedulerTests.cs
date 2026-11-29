using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace MelangeDB.Cluster.Tests;

/// <summary>
/// The handoff scheduler alone (phase 36): its own threads, a resumed await that stays on them, the
/// stall bound that hands work to the pool rather than holding it, and disposal.
/// </summary>
public class HandoffSchedulerTests
{
    [Fact]
    public async Task Work_runs_on_its_own_threads_with_the_default_scheduler_current()
    {
        using var scheduler = new HandoffScheduler("test", NullLogger.Instance);
        Assert.InRange(HandoffScheduler.DefaultThreadCount, 2, 8);
        Assert.Equal(HandoffScheduler.DefaultThreadCount, scheduler.MaximumConcurrencyLevel);

        var poolThread = true;
        var ownThread = false;
        TaskScheduler? current = null;
        await scheduler.Run(() =>
        {
            poolThread = Thread.CurrentThread.IsThreadPoolThread;
            ownThread = scheduler.IsCurrentThread;
            current = TaskScheduler.Current;
            return Task.CompletedTask;
        });

        Assert.False(poolThread);
        Assert.True(ownThread);

        // Hidden: a task a step starts without naming a scheduler goes to the pool, not here.
        Assert.Same(TaskScheduler.Default, current);
    }

    /// <summary>
    /// The hub's shape: a request awaits a reply that another thread (the link's reader) completes,
    /// inside a method the saga itself awaits. Both the request's and the saga's continuations run
    /// on a handoff thread, with no trip through the pool's queue. Without the hidden scheduler
    /// the outer continuation would be queued to the pool.
    /// </summary>
    [Fact]
    public async Task An_awaited_reply_resumes_the_caller_and_its_caller_on_a_handoff_thread()
    {
        using var scheduler = new HandoffScheduler("test", NullLogger.Instance);
        var reply = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);

        async Task<int> RequestAsync()
        {
            await scheduler.WhenCompleted(reply.Task).ConfigureAwait(false);
            return await reply.Task.ConfigureAwait(false);
        }

        var saga = Task.Run(async () =>
        {
            var answer = await RequestAsync().ConfigureAwait(false);
            return (answer, Thread.CurrentThread.IsThreadPoolThread, scheduler.IsCurrentThread);
        });

        await Task.Delay(50, TestContext.Current.CancellationToken);
        var reader = new Thread(() => reply.SetResult(42)) { IsBackground = true };
        reader.Start();

        var (result, onPool, onHandoffThread) = await saga.WaitAsync(TestTime.Dilated(TimeSpan.FromSeconds(10)), TestContext.Current.CancellationToken);
        Assert.Equal(42, result);
        Assert.False(onPool);
        Assert.True(onHandoffThread);
    }

    [Fact]
    public async Task A_failed_reply_still_resumes_and_rethrows()
    {
        using var scheduler = new HandoffScheduler("test", NullLogger.Instance);
        var reply = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var waiting = Task.Run(async () =>
        {
            await scheduler.WhenCompleted(reply.Task).ConfigureAwait(false);
            return await reply.Task.ConfigureAwait(false);
        });

        reply.SetException(new TimeoutException("timed out"));
        var failure = await Assert.ThrowsAsync<TimeoutException>(() => waiting);
        Assert.Equal("timed out", failure.Message);
    }

    /// <summary>
    /// A step that never returns holds its thread for good. With every thread held past the stall
    /// bound, queued work goes to the pool (logged once, EventId 1773) instead of waiting forever,
    /// and later work follows it until a thread comes free.
    /// </summary>
    [Fact]
    public async Task With_every_thread_stuck_past_the_bound_queued_work_moves_to_the_pool()
    {
        var logger = new RecordingLogger();
        var bound = TimeSpan.FromMilliseconds(500);
        using var scheduler = new HandoffScheduler("test", logger, threadCount: 2, stallBound: bound);
        using var gate = new ManualResetEventSlim();
        using var inside = new CountdownEvent(2);
        var stuck = Enumerable.Range(0, 2).Select(_ => scheduler.Run(() =>
        {
            inside.Signal();
            gate.Wait();
            return Task.CompletedTask;
        })).ToArray();
        try
        {
            Assert.True(inside.Wait(TestTime.Dilated(TimeSpan.FromSeconds(10)), TestContext.Current.CancellationToken));

            var first = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var queuedAt = Stopwatch.StartNew();
            _ = scheduler.Run(() =>
            {
                first.TrySetResult(Thread.CurrentThread.IsThreadPoolThread);
                return Task.CompletedTask;
            });
            Assert.True(await first.Task.WaitAsync(TestTime.Dilated(TimeSpan.FromSeconds(10)), TestContext.Current.CancellationToken));
            Assert.True(queuedAt.Elapsed >= bound / 2, $"moved after {queuedAt.Elapsed.TotalMilliseconds:F0} ms, before the threads were stuck for long");

            var second = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            _ = scheduler.Run(() =>
            {
                second.TrySetResult(Thread.CurrentThread.IsThreadPoolThread);
                return Task.CompletedTask;
            });
            Assert.True(await second.Task.WaitAsync(TestTime.Dilated(TimeSpan.FromSeconds(10)), TestContext.Current.CancellationToken));

            Assert.Equal(2, scheduler.MovedToPool);

            // The stall is logged after its work moves, on the thread that moved it, so the work can
            // have run, and the next item moved, before the log arrives.
            Assert.True(SpinWait.SpinUntil(
                () => logger.Entries.Any(static entry => entry.EventId.Id == 1773),
                TestTime.Dilated(TimeSpan.FromSeconds(10))));
            Assert.Single(logger.Entries, static entry => entry.EventId.Id == 1773);
        }
        finally
        {
            gate.Set();
        }

        await Task.WhenAll(stuck);

        // A thread came free: the stall is over, and work runs here again.
        var onPool = true;
        await scheduler.Run(() =>
        {
            onPool = Thread.CurrentThread.IsThreadPoolThread;
            return Task.CompletedTask;
        });
        Assert.False(onPool);
    }

    [Fact]
    public async Task Dispose_stops_the_threads_and_queued_and_later_work_still_runs()
    {
        var scheduler = new HandoffScheduler("test", NullLogger.Instance, threadCount: 1);
        using var gate = new ManualResetEventSlim();
        using var inside = new ManualResetEventSlim();
        var running = scheduler.Run(() =>
        {
            inside.Set();
            gate.Wait();
            return Task.CompletedTask;
        });
        Assert.True(inside.Wait(TestTime.Dilated(TimeSpan.FromSeconds(10)), TestContext.Current.CancellationToken));
        var queued = scheduler.Run(() => Task.CompletedTask);

        scheduler.Dispose();
        await queued.WaitAsync(TestTime.Dilated(TimeSpan.FromSeconds(10)), TestContext.Current.CancellationToken);
        var onPool = false;
        await scheduler.Run(() =>
        {
            onPool = Thread.CurrentThread.IsThreadPoolThread;
            return Task.CompletedTask;
        }).WaitAsync(TestTime.Dilated(TimeSpan.FromSeconds(10)), TestContext.Current.CancellationToken);
        Assert.True(onPool);

        // The running task is not abandoned; its thread exits once it returns.
        Assert.True(scheduler.AnyThreadAlive);
        gate.Set();
        await running;
        await ClusterFixture.WaitUntilAsync(() => !scheduler.AnyThreadAlive, "the handoff thread exited");
    }

    internal sealed class RecordingLogger : ILogger
    {
        public ConcurrentQueue<(LogLevel Level, EventId EventId, string Message)> Entries { get; } = new();

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Entries.Enqueue((logLevel, eventId, formatter(state, exception)));
    }
}
