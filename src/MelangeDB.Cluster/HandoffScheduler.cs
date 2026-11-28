using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.Logging;

namespace MelangeDB.Cluster;

/// <summary>
/// A few dedicated threads that run a handoff saga's steps, so a step never waits in the shared
/// thread pool's queue (phase 36). Under load the pool held thousands of queued work items while
/// the process used a third of its cores, and each round trip of the saga waited in that queue
/// twice, once for the node to answer and once for the hub to resume: a round trip went from about
/// 45 ms to about 160 ms with nothing more to do. Phase 30 moved the liveness ping off the pool for
/// the same reason. The shard node answers <c>handoff-freeze</c>, <c>handoff-import</c>,
/// <c>handoff-release</c> and <c>handoff-abort</c> here (<see cref="NodeLink.DedicatedTypes"/>), and
/// the hub resumes the saga here after each reply (<see cref="NodeLink.RequestAsync"/>'s
/// <c>resumeOn</c>).
/// <para>
/// Everything it runs hides the scheduler (<see cref="TaskCreationOptions.HideScheduler"/>). That
/// is required: an <c>await</c> that completes while a non-default scheduler is current is not run
/// inline but queued to the pool, which would put the wait back; and code a step reaches that starts
/// a task without naming a scheduler must not land on these threads by accident.
/// </para>
/// <para>
/// A step that never returns would hold a thread forever, and nothing can take it back. So if every
/// thread has been inside one step for longer than the stall bound while work is queued, the queued
/// work moves to the shared pool (EventId 1773): the scheduler degrades to the path it replaced and
/// never holds work indefinitely. After <see cref="Dispose"/>, queued and later work runs on the pool
/// too, so no continuation is stranded at shutdown.
/// </para>
/// </summary>
internal sealed partial class HandoffScheduler : TaskScheduler, IDisposable
{
    /// <summary>
    /// The thread count: an eighth of the logical processors, from 2 to 8 (4 on a 32-thread host).
    /// Not a setting until a measurement asks for one (phase 36, decision 1). A step is a lock hold
    /// and an append, about a millisecond, so one thread covers the measured handoff rate many times
    /// over; the second keeps one slow step (an append that triggers a deferred snapshot runs it on
    /// that thread) from holding up the rest.
    /// </summary>
    internal static int DefaultThreadCount => Math.Clamp(Environment.ProcessorCount / 8, 2, 8);

    /// <summary>
    /// How long every thread must have been inside one step, with work queued, before the queue moves
    /// to the pool. A healthy step takes milliseconds and the hub gives up on a request after 15 s,
    /// so 2 s means something is wedged (the write lock, the disk, an application callback) while
    /// leaving a moved request time to be answered.
    /// </summary>
    internal static readonly TimeSpan DefaultStallBound = TimeSpan.FromSeconds(2);

    // The scheduler whose worker this thread is: tasks are run inline only on their own threads.
    [ThreadStatic]
    private static HandoffScheduler? t_owner;

    private readonly ConcurrentQueue<Task> _queue = new();
    private readonly SemaphoreSlim _ready = new(0);
    private readonly Thread[] _threads;

    // Per worker: the Stopwatch timestamp its current task started at, or 0 while it waits.
    private readonly long[] _runningSince;
    private readonly long _stallTicks;
    private readonly Timer _watchdog;
    private readonly ILogger _logger;
    private readonly string _owner;
    private volatile bool _disposed;
    private int _stallReported;
    private long _movedToPool;

    /// <param name="owner">Names the runtime in the stall log ("hub", "node 'name'").</param>
    /// <param name="logger">Where the stall warning goes.</param>
    /// <param name="threadCount">Tests only; <see cref="DefaultThreadCount"/> otherwise.</param>
    /// <param name="stallBound">Tests only; <see cref="DefaultStallBound"/> otherwise.</param>
    public HandoffScheduler(string owner, ILogger logger, int? threadCount = null, TimeSpan? stallBound = null)
    {
        _owner = owner;
        _logger = logger;
        var count = threadCount ?? DefaultThreadCount;
        ArgumentOutOfRangeException.ThrowIfLessThan(count, 1, nameof(threadCount));
        var bound = stallBound ?? DefaultStallBound;
        _stallTicks = (long)(bound.TotalSeconds * Stopwatch.Frequency);
        _runningSince = new long[count];
        _threads = new Thread[count];
        for (var i = 0; i < count; i++)
        {
            _threads[i] = new Thread(Work) { IsBackground = true, Name = $"MelangeDB handoff {i}" };
            _threads[i].Start(i);
        }

        // The timer covers work queued before the stall began, when nothing new is enqueued to
        // notice it. Its callbacks run on the pool, which is fine for a fallback that only matters
        // once the dedicated threads are stuck.
        var period = TimeSpan.FromTicks(Math.Max(bound.Ticks / 2, TimeSpan.TicksPerMillisecond * 10));
        _watchdog = new Timer(static state => ((HandoffScheduler)state!).CheckStall(), this, period, period);
    }

    /// <summary>The dedicated threads.</summary>
    public override int MaximumConcurrencyLevel => _threads.Length;

    /// <summary>Tests: whether any dedicated thread is still running.</summary>
    internal bool AnyThreadAlive => _threads.Any(static t => t.IsAlive);

    /// <summary>Tests: work items moved to the shared pool by a stall or by disposal.</summary>
    internal long MovedToPool => Interlocked.Read(ref _movedToPool);

    /// <summary>Whether the calling thread is one of this scheduler's.</summary>
    internal bool IsCurrentThread => t_owner == this;

    /// <summary>
    /// Runs <paramref name="work"/> on a dedicated thread, with the scheduler hidden from it. Never
    /// throws for scheduling reasons: after disposal the work runs on the pool.
    /// </summary>
    public Task Run(Func<Task> work) =>
        Task.Factory.StartNew(
            work,
            CancellationToken.None,
            TaskCreationOptions.HideScheduler | TaskCreationOptions.DenyChildAttach,
            this).Unwrap();

    /// <summary>
    /// A task that completes on a dedicated thread once <paramref name="task"/> has, whatever its
    /// outcome; or at once, on the calling thread, when it already has. Awaiting it with
    /// <c>ConfigureAwait(false)</c> resumes the caller on that thread, inline, rather than through
    /// the pool. The caller observes <paramref name="task"/>'s own result afterwards.
    /// </summary>
    public Task WhenCompleted(Task task) =>
        task.IsCompleted
            ? Task.CompletedTask
            : task.ContinueWith(
                static _ => { },
                CancellationToken.None,
                TaskContinuationOptions.HideScheduler | TaskContinuationOptions.DenyChildAttach,
                this);

    protected override void QueueTask(Task task)
    {
        if (_disposed)
        {
            MoveToPool(task);
            return;
        }

        _queue.Enqueue(task);
        _ready.Release();

        // Disposal sets the flag before it drains the queue, so either the drain saw this task or
        // this check sees the flag; a task enqueued in between is never left behind.
        if (_disposed)
            DrainToPool();
        else
            CheckStall();
    }

    protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) =>
        !taskWasPreviouslyQueued && t_owner == this && TryExecuteTask(task);

    protected override IEnumerable<Task> GetScheduledTasks() => _queue.ToArray();

    private void Work(object? state)
    {
        var index = (int)state!;
        t_owner = this;
        while (true)
        {
            _ready.Wait();
            if (_disposed)
                return;
            if (!_queue.TryDequeue(out var task))
                continue; // Taken by a stall's move to the pool; its signal is spare.
            Volatile.Write(ref _runningSince[index], Math.Max(1, Stopwatch.GetTimestamp()));
            try
            {
                TryExecuteTask(task);
            }
            finally
            {
                Volatile.Write(ref _runningSince[index], 0);

                // A thread came free, so any stall is over; the next one is reported again.
                if (Volatile.Read(ref _stallReported) != 0)
                    Volatile.Write(ref _stallReported, 0);
            }
        }
    }

    /// <summary>
    /// Moves the queue to the pool when every thread has been inside one task past the stall bound,
    /// and logs that once per stall: until a thread comes free, later work moves without a log.
    /// </summary>
    private void CheckStall()
    {
        if (_disposed || _queue.IsEmpty)
            return;
        var now = Stopwatch.GetTimestamp();
        var newest = 0L;
        for (var i = 0; i < _runningSince.Length; i++)
        {
            var since = Volatile.Read(ref _runningSince[i]);
            if (since == 0 || now - since < _stallTicks)
                return; // A thread is free, or its task is recent: not stalled.

            newest = Math.Max(newest, since);
        }

        var moved = DrainToPool();
        if (moved > 0 && Interlocked.Exchange(ref _stallReported, 1) == 0)
        {
            LogStalled(
                _logger, _threads.Length, _owner, Stopwatch.GetElapsedTime(newest, now).TotalMilliseconds, moved);
        }
    }

    private int DrainToPool()
    {
        var moved = 0;
        while (_queue.TryDequeue(out var task))
        {
            MoveToPool(task);
            moved++;
        }

        return moved;
    }

    private void MoveToPool(Task task)
    {
        Interlocked.Increment(ref _movedToPool);
        ThreadPool.UnsafeQueueUserWorkItem(
            static state => state.Scheduler.TryExecuteTask(state.Task), (Scheduler: this, Task: task), preferLocal: false);
    }

    /// <summary>
    /// Stops the threads once their current tasks return, and moves queued work to the pool. Does
    /// not wait for a running task: one that never returns must not hang shutdown.
    /// </summary>
    public void Dispose()
    {
        if (_disposed)
            return;
        _disposed = true;
        _watchdog.Dispose();
        DrainToPool();
        _ready.Release(_threads.Length);
    }

    [LoggerMessage(EventId = 1773, EventName = "HandoffSchedulerStalled", Level = LogLevel.Warning,
        Message = "All {Threads} handoff threads on the {Owner} have been inside one step each for at least {StalledMs:F0} ms; " +
            "{Moved} queued handoff steps moved to the shared thread pool. A step is stuck on the write lock, the disk, " +
            "or an application callback (IHandoffSet, IShardTransferListener).")]
    private static partial void LogStalled(ILogger logger, int threads, string owner, double stalledMs, int moved);
}
