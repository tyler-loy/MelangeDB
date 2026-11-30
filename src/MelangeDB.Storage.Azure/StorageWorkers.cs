using System.Diagnostics;

namespace MelangeDB.Storage.Azure;

/// <summary>
/// Threads of the storage's own for its blocking requests, so that none of them waits in, or holds a
/// thread of, the .NET thread pool (road-to-0.6 phase 40). Measured on a real account on 2026-11-30:
/// with the drivers' background work on the pool (saved-file uploads on a timer, segment preparations
/// and seals on tasks, replica refreshes, ranged reads fanned out with <see cref="Parallel"/>), a node
/// under load starved the pool, which grows by a thread or two a second; storage work queued behind
/// itself until requests missed their deadline, and a commit waiting for a segment's preparation
/// waited for the pool. One set per storage instance, shared by every store and mirror it opens.
/// <list type="bullet">
/// <item><b>Bounded.</b> At most <see cref="MaxThreads"/> threads, however many shards the node holds.
/// A thread starts when work arrives and none is free, and ends after <see cref="IdleTimeout"/> with
/// nothing to do, so an idle storage holds none.</item>
/// <item><b>Three lanes.</b> <see cref="Urgent"/> is what a commit may wait for: a log segment's
/// preparation. <see cref="Background"/> is the saved files' uploads, seals, and the helpers of
/// ranged reads; <see cref="Refresh"/> is replicas' refreshes, which can be long. Urgent work goes
/// first and may use every thread; the other two together leave at least one thread in eight to it,
/// and refreshes use at most half the threads.</item>
/// <item><b>Periodic work</b> (<see cref="Every"/>) is timed by one clock thread, which only queues
/// it, and a tick still queued or running when the next is due is skipped.</item>
/// </list>
/// A task on these threads hides the scheduler, so what it starts without naming one goes to the pool
/// as usual. A wait for one of their tasks runs it inline only on one of these threads.
/// </summary>
internal sealed class StorageWorkers
{
    /// <summary>
    /// The threads when <c>IoThreads</c> is 0: twice the logical processors, from 16 to 64. A request
    /// is a few milliseconds of waiting on the network, not of CPU; 16 covers a node of 64 shards
    /// uploading their saved files and refreshing their replicas, with room for a burst.
    /// </summary>
    public static int DefaultThreads => Math.Clamp(Environment.ProcessorCount * 2, 16, 64);

    /// <summary>The most <c>IoThreads</c> may be.</summary>
    public const int MaxConfigurableThreads = 1024;

    /// <summary>How long a thread with nothing to do waits before it ends.</summary>
    public static readonly TimeSpan IdleTimeout = TimeSpan.FromSeconds(30);

    [ThreadStatic]
    private static StorageWorkers? t_owner;

    private readonly Lock _gate = new();
    private readonly string _name;
    private readonly TimeSpan _idleTimeout;
    private readonly Queue<Task> _urgent = new();
    private readonly Queue<Task> _background = new();
    private readonly Queue<Task> _refresh = new();
    private readonly List<Worker> _idle = [];
    private readonly int _nonUrgentLimit;
    private readonly int _refreshLimit;
    private int _threads;
    private int _nonUrgentRunning;
    private int _refreshRunning;
    private int _started;

    // The clock: periodic work, and the thread that queues it when due.
    private readonly Lock _clockGate = new();
    private readonly List<Periodic> _periodic = [];
    private readonly AutoResetEvent _clockWake = new(false);
    private bool _clockRunning;

    /// <param name="name">Names the threads: "Azure Files", "Azure Blob".</param>
    /// <param name="threads">The most threads at once; 0 for <see cref="DefaultThreads"/>.</param>
    /// <param name="idleTimeout">Tests only; <see cref="IdleTimeout"/> otherwise.</param>
    public StorageWorkers(string name, int threads = 0, TimeSpan? idleTimeout = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(threads);
        _name = name;
        MaxThreads = threads == 0 ? DefaultThreads : threads;
        _idleTimeout = idleTimeout ?? IdleTimeout;
        _nonUrgentLimit = Math.Max(1, MaxThreads - Math.Max(1, MaxThreads / 8));
        _refreshLimit = Math.Max(1, MaxThreads / 2);
        Urgent = new Lane(this, LaneKind.Urgent);
        Background = new Lane(this, LaneKind.Background);
        Refresh = new Lane(this, LaneKind.Refresh);
    }

    /// <summary>The most threads at once.</summary>
    public int MaxThreads { get; }

    /// <summary>What a commit may wait for: a segment's preparation.</summary>
    public TaskScheduler Urgent { get; }

    /// <summary>Saved files' uploads, seals, and ranged reads' helpers.</summary>
    public TaskScheduler Background { get; }

    /// <summary>Replicas' refreshes.</summary>
    public TaskScheduler Refresh { get; }

    /// <summary>Whether the calling thread is one of these.</summary>
    public bool IsCurrentThread => t_owner == this;

    /// <summary>Tests: the threads alive now.</summary>
    internal int Threads
    {
        get
        {
            lock (_gate)
            {
                return _threads;
            }
        }
    }

    /// <summary>Tests: the threads ever started.</summary>
    internal int Started => Volatile.Read(ref _started);

    /// <summary>Runs <paramref name="work"/> on one of these threads, in <paramref name="lane"/>.</summary>
    public Task Run(Action work, TaskScheduler lane) =>
        Task.Factory.StartNew(work, CancellationToken.None, TaskCreationOptions.HideScheduler | TaskCreationOptions.DenyChildAttach, lane);

    /// <summary>Runs <paramref name="work"/> on one of these threads, in <paramref name="lane"/>.</summary>
    public Task<T> Run<T>(Func<T> work, TaskScheduler lane) =>
        Task.Factory.StartNew(work, CancellationToken.None, TaskCreationOptions.HideScheduler | TaskCreationOptions.DenyChildAttach, lane);

    /// <summary>
    /// Runs <paramref name="body"/> for every index below <paramref name="count"/>, up to
    /// <paramref name="parallel"/> at once: on the calling thread, and on helpers queued in
    /// <see cref="Background"/>. The caller takes indices itself until none is left, so it never waits
    /// for a helper that has not started, whatever else these threads are doing; and it returns once
    /// every index taken has finished. After a failure no further index is taken, and every failure is
    /// thrown together as an <see cref="AggregateException"/>, as <see cref="Parallel.For(int, int, Action{int})"/>
    /// throws them.
    /// </summary>
    public void ForEach(int count, int parallel, Action<int> body)
    {
        if (count <= 0)
            return;
        var fan = new Fan(count, body);
        var helpers = Math.Min(parallel, count) - 1;
        for (var i = 0; i < helpers; i++)
            Run(fan.Help, Background);
        fan.Help();
        fan.WaitForHelpers();
        if (fan.Failures is { } failures)
            throw new AggregateException(failures);
    }

    /// <summary>
    /// Queues <paramref name="tick"/> in <see cref="Background"/> every <paramref name="period"/>,
    /// first one period from now, until the registration is stopped. A tick that is still queued or
    /// running when the next is due skips that one. <paramref name="tick"/> must not throw.
    /// </summary>
    public Periodic Every(TimeSpan period, Action tick)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(period, TimeSpan.Zero);
        var periodic = new Periodic(this, period, tick);
        lock (_clockGate)
        {
            _periodic.Add(periodic);
            if (!_clockRunning)
            {
                _clockRunning = true;
                new Thread(Clock) { IsBackground = true, Name = $"MelangeDB {_name} storage clock" }.Start();
            }
        }

        _clockWake.Set();
        return periodic;
    }

    private void Clock()
    {
        while (true)
        {
            var wait = TimeSpan.FromSeconds(1);
            List<Periodic> due = [];
            lock (_clockGate)
            {
                if (_periodic.Count == 0)
                {
                    _clockRunning = false;
                    return;
                }

                var now = Stopwatch.GetTimestamp();
                foreach (var periodic in _periodic)
                {
                    var until = Stopwatch.GetElapsedTime(now, periodic.NextDue);
                    if (until <= TimeSpan.Zero)
                    {
                        periodic.NextDue = now + periodic.PeriodTicks;
                        due.Add(periodic);
                        until = periodic.Period;
                    }

                    if (until < wait)
                        wait = until;
                }
            }

            foreach (var periodic in due)
                periodic.Queue();
            _clockWake.WaitOne(wait);
        }
    }

    private void Forget(Periodic periodic)
    {
        lock (_clockGate)
        {
            _periodic.Remove(periodic);
        }

        _clockWake.Set();
    }

    private void Enqueue(Task task, LaneKind lane)
    {
        lock (_gate)
        {
            (lane switch
            {
                LaneKind.Urgent => _urgent,
                LaneKind.Background => _background,
                _ => _refresh,
            }).Enqueue(task);
            WakeOrStart();
        }
    }

    /// <summary>A free thread for queued work, or a new one when none is free and there is room. Caller holds the gate.</summary>
    private void WakeOrStart()
    {
        if (!HasTakeable())
            return;
        if (_idle.Count > 0)
        {
            var worker = _idle[^1];
            _idle.RemoveAt(_idle.Count - 1);
            worker.Signal.Set();
            return;
        }

        if (_threads >= MaxThreads)
            return;
        _threads++;
        var index = Interlocked.Increment(ref _started);
        new Thread(Work) { IsBackground = true, Name = $"MelangeDB {_name} storage I/O {index}" }.Start();
    }

    private bool HasTakeable() =>
        _urgent.Count > 0
        || (_nonUrgentRunning < _nonUrgentLimit && (_background.Count > 0 || (_refresh.Count > 0 && _refreshRunning < _refreshLimit)));

    /// <summary>The next work this thread may take, by lane. Caller holds the gate.</summary>
    private bool TryTake(out Task task, out LaneKind lane)
    {
        if (_urgent.TryDequeue(out task!))
        {
            lane = LaneKind.Urgent;
            return true;
        }

        if (_nonUrgentRunning < _nonUrgentLimit)
        {
            if (_background.TryDequeue(out task!))
            {
                _nonUrgentRunning++;
                lane = LaneKind.Background;
                return true;
            }

            if (_refreshRunning < _refreshLimit && _refresh.TryDequeue(out task!))
            {
                _nonUrgentRunning++;
                _refreshRunning++;
                lane = LaneKind.Refresh;
                return true;
            }
        }

        lane = default;
        return false;
    }

    private void Work()
    {
        t_owner = this;
        var self = new Worker();
        while (true)
        {
            Task task;
            LaneKind lane;
            lock (_gate)
            {
                if (!TryTake(out task, out lane))
                {
                    _idle.Add(self);
                    self.Signal.Reset();
                    task = null!;
                }
            }

            if (task is null)
            {
                if (self.Signal.Wait(_idleTimeout))
                    continue;
                lock (_gate)
                {
                    // Woken meanwhile, by work that is now this thread's to take: carry on.
                    if (!_idle.Remove(self))
                        continue;
                    _threads--;
                    return;
                }
            }

            ((Lane)(lane switch
            {
                LaneKind.Urgent => Urgent,
                LaneKind.Background => Background,
                _ => Refresh,
            })).Execute(task);

            if (lane != LaneKind.Urgent)
            {
                lock (_gate)
                {
                    _nonUrgentRunning--;
                    if (lane == LaneKind.Refresh)
                        _refreshRunning--;

                    // A slot came free: work held back by the lanes' limits may go now.
                    WakeOrStart();
                }
            }
        }
    }

    private enum LaneKind
    {
        Urgent,
        Background,
        Refresh,
    }

    private sealed class Worker
    {
        public ManualResetEventSlim Signal { get; } = new(false);
    }

    private sealed class Lane(StorageWorkers workers, LaneKind kind) : TaskScheduler
    {
        public override int MaximumConcurrencyLevel => workers.MaxThreads;

        public void Execute(Task task) => TryExecuteTask(task);

        protected override void QueueTask(Task task) => workers.Enqueue(task, kind);

        // Inline only on these threads: a wait elsewhere waits for them.
        protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) =>
            t_owner == workers && TryExecuteTask(task);

        protected override IEnumerable<Task> GetScheduledTasks() => [];
    }

    /// <summary>The indices of one <see cref="ForEach"/>, shared by the caller and its helpers.</summary>
    private sealed class Fan(int count, Action<int> body)
    {
        private readonly Lock _gate = new();
        private readonly ManualResetEventSlim _idle = new(true);
        private int _next = -1;
        private int _active;
        private volatile bool _stop;
        private List<Exception>? _failures;

        public List<Exception>? Failures => _failures;

        public void Help()
        {
            lock (_gate)
            {
                if (_active++ == 0)
                    _idle.Reset();
            }

            try
            {
                while (!_stop)
                {
                    var index = Interlocked.Increment(ref _next);
                    if (index >= count)
                        break;
                    try
                    {
                        body(index);
                    }
                    catch (Exception exception)
                    {
                        lock (_gate)
                        {
                            (_failures ??= []).Add(exception);
                        }

                        _stop = true;
                    }
                }
            }
            finally
            {
                lock (_gate)
                {
                    if (--_active == 0)
                        _idle.Set();
                }
            }
        }

        /// <summary>
        /// Waits for the helpers inside an index. One that starts later takes none: every index is
        /// taken by then, or a failure stopped them.
        /// </summary>
        public void WaitForHelpers() => _idle.Wait();
    }

    /// <summary>One piece of periodic work (<see cref="Every"/>).</summary>
    internal sealed class Periodic
    {
        private readonly StorageWorkers _workers;
        private readonly Action _tick;
        private readonly Lock _gate = new();
        private readonly ManualResetEventSlim _notRunning = new(true);
        private bool _queued;
        private bool _stopped;

        public Periodic(StorageWorkers workers, TimeSpan period, Action tick)
        {
            _workers = workers;
            _tick = tick;
            Period = period;
            PeriodTicks = (long)(period.TotalSeconds * Stopwatch.Frequency);
            NextDue = Stopwatch.GetTimestamp() + PeriodTicks;
        }

        public TimeSpan Period { get; }

        public long PeriodTicks { get; }

        // The clock's alone.
        public long NextDue { get; set; }

        public void Queue()
        {
            lock (_gate)
            {
                if (_queued || _stopped || !_notRunning.IsSet)
                    return; // The last tick has not run yet, or still runs: this one is skipped.
                _queued = true;
            }

            _workers.Run(Fire, _workers.Background);
        }

        private void Fire()
        {
            lock (_gate)
            {
                _queued = false;
                if (_stopped)
                    return;
                _notRunning.Reset();
            }

            try
            {
                _tick();
            }
            finally
            {
                _notRunning.Set();
            }
        }

        /// <summary>
        /// No tick starts after this returns. Waits up to <paramref name="wait"/> for one that is
        /// running; true when none is running any more.
        /// </summary>
        public bool Stop(TimeSpan wait)
        {
            lock (_gate)
            {
                _stopped = true;
            }

            _workers.Forget(this);
            return _notRunning.Wait(wait);
        }
    }
}
