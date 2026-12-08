using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace MelangeDB.Core;

/// <summary>
/// Fires timer rows: a projection consumer over the tables declaring <c>Scheduled</c>, driven by
/// an initial scan at startup plus the engine's commit-observer seam — never by polling. All
/// pending fires live in memory and are rebuilt from current rows on restart; a repeating timer's
/// next fire derives from its interval, so an idle tick appends nothing to the log. Dispatch is a
/// single-threaded loop over one <see cref="TimeProvider"/> timer armed at the earliest due entry
/// — reducer transactions serialize on the engine's write lock regardless, so a worker pool would
/// buy nothing (see <c>Scheduler:MaxConcurrentTicks</c>). Its failure mode is deliberate: one
/// slow tick delays every other timer, made visible by <c>melange.scheduler.overruns</c>.
/// <para>
/// A fire may land up to two milliseconds <em>early</em>, and an interval shorter than the
/// platform's timer quantum (~15.6ms on Windows) fires in small bursts rather than on cadence.
/// Both follow from the wait being quantized; the alternative to firing early is spinning on a
/// residual no timer can wait for. Rescheduling is anchored to the entry's due time either way,
/// so nothing drifts.
/// </para>
/// </summary>
public sealed class MelangeScheduler : ICommitObserver, IDisposable
{
    /// <summary>The identity scheduled fires run as — what <c>ctx.Caller</c> is inside a tick.</summary>
    public static Identity Caller { get; } = Identity.Hash("melange/scheduler");

    private readonly MelangeEngine _engine;
    private readonly MelangeReducerHost _host;
    private readonly IOptionsMonitor<MelangeDbOptions> _options;
    private readonly TimeProvider _time;
    private readonly ILogger _logger;
    private readonly Lock _lock = new();
    private readonly Dictionary<TableId, TimerTable> _tables = [];

    // How early a fire may be. An entry due within this window is fired now rather than waited
    // for, and Rearm never arms a delay below it — together those stop the early-wake spin (see
    // Rearm) without lengthening any wait. Two milliseconds because ITimer.Change truncates its
    // delay to whole milliseconds, so a wake is already up to 1ms early before any platform jitter.
    private static readonly TimeSpan FireTolerance = TimeSpan.FromMilliseconds(2);
    private ITimer? _timer;
    private IDisposable? _reload;
    private int _processing;
    private bool _rescanRequested;

    /// <summary>Test-only: invoked at the top of each drain iteration; throwing exercises the fault path.</summary>
    internal Action? DrainFaultInjection { get; set; }

    /// <summary>Test-only: runs a drain the way the timer callback does, to exercise re-entrancy.</summary>
    internal void PumpForTest() => ProcessDueFires();
    private volatile bool _started;
    private volatile bool _stopped;

    public MelangeScheduler(
        MelangeEngine engine,
        MelangeReducerHost host,
        IOptionsMonitor<MelangeDbOptions> options,
        ILoggerFactory? loggerFactory = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(engine);
        ArgumentNullException.ThrowIfNull(host);
        ArgumentNullException.ThrowIfNull(options);
        _engine = engine;
        _host = host;
        _options = options;
        _time = timeProvider ?? TimeProvider.System;
        _logger = (loggerFactory ?? NullLoggerFactory.Instance).CreateLogger<MelangeScheduler>();
    }

    /// <summary>
    /// Builds the pending set from current timer rows, registers as a commit observer, and fires
    /// anything already due — including downtime catch-up per <c>Scheduler:CatchUpAfterDowntime</c>.
    /// Throws when a scheduled table names an unregistered reducer, so the omission fails startup
    /// rather than silently never ticking.
    /// </summary>
    internal void Start()
    {
        var scheduled = _engine.Schema.Tables.Where(table => table.Scheduled is not null).ToList();
        if (scheduled.Count == 0)
            return;
        foreach (var table in scheduled)
        {
            if (_host.Reducers.All(descriptor => descriptor.Name != table.Scheduled))
            {
                throw new InvalidOperationException(
                    $"Table '{table.Name}' schedules reducer '{table.Scheduled}', which is not registered. " +
                    "Register it with AddReducersFrom or remove the Scheduled declaration.");
            }
        }

        var catchUp = _options.CurrentValue.Scheduler.CatchUpAfterDowntime;
        var now = _time.GetUtcNow();
        var anchor = _engine.RecoveredTailTimestamp?.ToDateTimeOffset() ?? now;
        if (anchor > now)
            anchor = now;

        // Scan and observer registration happen under one write-lock hold, so no commit can slip
        // between the snapshot and the stream of observed records.
        _engine.ReadConsistent(_ =>
        {
            lock (_lock)
            {
                foreach (var schema in scheduled)
                {
                    var table = new TimerTable(schema, ScheduleAtIndexOf(schema));
                    _tables.Add(schema.Id, table);
                    foreach (var (key, row) in _engine.HotStore.Scan(schema.Id))
                        table.Entries[key] = RecoveredEntry(table, key, row.ToArray(), anchor, now, catchUp);
                }
            }

            _engine.AddCommitObserver(this);
        });

        // What the pending set looks like at start: how many timers each scheduled table
        // registered, and for the earliest, how far out its first fire is. A scheduled table that
        // scanned zero rows, or whose next fire is implausibly far out, is diagnosable here rather
        // than by inferring it from a reducer's side effects. Info for the summary, Debug for the
        // per-table and per-entry detail (enable MelangeDB's scheduler logger at Debug to get it).
        lock (_lock)
        {
            var totalTimers = 0;
            foreach (var table in _tables.Values)
            {
                totalTimers += table.Entries.Count;
                LogMessages.SchedulerTableRegistered(_logger, table.Schema.Name, table.Schema.Scheduled!, table.Entries.Count);
                foreach (var entry in table.Entries.Values)
                {
                    LogMessages.SchedulerEntryRegistered(
                        _logger,
                        table.Schema.Name,
                        (entry.Due - now).TotalMilliseconds,
                        entry.Interval?.TotalMilliseconds ?? -1,
                        entry.CatchUpRemaining);
                }
            }

            LogMessages.SchedulerStarted(_logger, totalTimers, _tables.Count, anchor, now);
        }

        _timer = _time.CreateTimer(
            static state => ((MelangeScheduler)state!).ProcessDueFires(),
            this,
            Timeout.InfiniteTimeSpan,
            Timeout.InfiniteTimeSpan);
        _started = true;
        _reload = _options.OnChange(_ => ProcessDueFires());
        ProcessDueFires();
    }

    /// <summary>How long <see cref="Stop"/> waits for a fire that was already in flight.</summary>
    private static readonly TimeSpan StopDrainTimeout = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Stops arming and firing. Pending timer rows are data; they survive to the next start.
    /// <para>
    /// Setting the flag is not enough on its own: a fire that already passed the guard runs on the
    /// timer's thread, and disposing the timer does not recall it. Left alone it commits after the
    /// host has drained, checkpointed, and announced the LSN it flushed at — so this waits it out,
    /// and the fire is counted in that announcement instead of arriving behind it. The engine
    /// refuses a post-drain write regardless (see <see cref="MelangeEngine.Drain"/>); waiting is
    /// what lets the fire finish and be included rather than be refused.
    /// </para>
    /// </summary>
    internal void Stop()
    {
        _stopped = true;
        _reload?.Dispose();
        _timer?.Dispose();

        var deadline = Stopwatch.GetTimestamp() + (long)(StopDrainTimeout.TotalSeconds * Stopwatch.Frequency);
        var spin = new SpinWait();
        while (Volatile.Read(ref _processing) == 1 && Stopwatch.GetTimestamp() < deadline)
            spin.SpinOnce();

        // Timed out: the fire is still running and will be refused by the engine's gate rather
        // than land after the flush. Said out loud, because a shutdown that had to abandon a
        // reducer mid-flight is worth knowing about.
        if (Volatile.Read(ref _processing) == 1)
            LogMessages.SchedulerStopAbandonedFire(_logger, StopDrainTimeout.TotalSeconds);
    }

    public void Dispose() => Stop();

    /// <summary>
    /// Maintains the pending set from committed timer-row ops — the same records every other
    /// projection consumes. Runs under the engine's write lock; it must stay cheap and never fire.
    /// </summary>
    public void OnCommit(CommitRecord record)
    {
        if (!_started || _stopped)
            return;
        var touched = false;
        lock (_lock)
        {
            foreach (var op in record.WriteSet)
            {
                if (!_tables.TryGetValue(op.Table, out var table))
                    continue;
                touched = true;
                if (op.Kind == RowOpKind.Delete)
                {
                    table.Entries.Remove(op.Key);
                    continue;
                }

                var row = op.Row.ToArray();
                var schedule = ReadScheduleAt(table.Schema, table.ScheduleAtIndex, row);
                var committedAt = record.Timestamp.ToDateTimeOffset();
                var due = schedule.IsInterval
                    ? committedAt + ClampInterval(schedule.Every)
                    : schedule.DueAt.ToDateTimeOffset();
                if (table.Entries.TryGetValue(op.Key, out var entry))
                {
                    entry.Row = row;
                    entry.Interval = schedule.IsInterval ? ClampInterval(schedule.Every) : null;
                    entry.Due = due;
                    entry.CatchUpRemaining = 0;
                    entry.Generation++;
                }
                else
                {
                    table.Entries[op.Key] = new TimerEntry(op.Key, row)
                    {
                        Interval = schedule.IsInterval ? ClampInterval(schedule.Every) : null,
                        Due = due,
                    };
                }
            }
        }

        if (touched)
            Rearm();
    }

    /// <summary>
    /// The dispatch loop: repeatedly fire the earliest due entry until none remain, then re-arm.
    /// Reentrant invocations (a fire advancing a manual clock, an options reload mid-loop) fold
    /// into the running loop, which re-scans after every fire.
    /// </summary>
    /// <summary>
    /// The dispatch loop: fire every due entry, then re-arm the timer at the next earliest.
    /// <para>
    /// Only one drain runs at a time, and it never loses a wake. Every caller (the timer callback,
    /// an options reload, a start) requests a scan; whoever wins the guard drains and keeps draining
    /// while any request arrived while it was working. A caller that finds the guard already held
    /// does <b>not</b> just return and drop its re-arm — it leaves the request flag set, and the
    /// in-flight drainer picks it up before it exits. That closes a real re-entrancy race: the bare
    /// guard let a caller that lost the guard return having armed nothing, and whether the in-flight
    /// drain's own re-arm then covered it depended on the interleaving. A world committing regularly
    /// re-armed on the next <see cref="OnCommit"/> regardless, which is why the race is not urgent —
    /// but the flag makes it impossible to lose a request at all.
    /// </para>
    /// </summary>
    private void ProcessDueFires()
    {
        // On a local log every fire completes synchronously, so the drain runs to its end on this
        // thread exactly as before road-to-0.7 phase 41, and anything it throws is thrown here. On a
        // shipped log a fire awaits its commit's durability (decision 6), and the drain carries on
        // where that completes, still holding the guard, so no second drain starts meanwhile.
        var drain = ProcessDueFiresAsync();
        if (drain.IsCompleted)
            drain.GetAwaiter().GetResult();
        else
            _ = ObserveAsync(drain);
    }

    /// <summary>A drain that went asynchronous: nothing waits for it, so a fault is logged rather than lost.</summary>
    private async Task ObserveAsync(ValueTask drain)
    {
        try
        {
            await drain.ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            LogMessages.SchedulerDrainFaulted(_logger, exception);
        }
    }

    private async ValueTask ProcessDueFiresAsync()
    {
        if (!_started || _stopped)
            return;

        // Request a scan, then drain while requests keep arriving. The flag is set before the guard
        // is tested, so a caller that loses the guard has already recorded its request for the
        // winner to honour.
        Volatile.Write(ref _rescanRequested, true);
        while (Volatile.Read(ref _rescanRequested))
        {
            if (Interlocked.Exchange(ref _processing, 1) == 1)
            {
                // Another drain holds the guard; it will see the flag we set above before it exits,
                // so this request is not lost. (Re-entry here is normal — a few times a minute under
                // load — and now always honoured rather than dropped.)
                LogMessages.SchedulerDrainReentered(_logger);
                return;
            }

            try
            {
                Volatile.Write(ref _rescanRequested, false);
                try
                {
                    await DrainAsync().ConfigureAwait(false);
                }
                catch (Exception exception)
                {
                    // One faulting drain must not wedge every timer, and must not skip the re-arm
                    // below. It also must not crash the process: the timer callback (see Start) is a
                    // bare delegate with no handler of its own, so an exception propagating out of
                    // here would terminate the process rather than fail one tick. Caught, logged,
                    // and re-armed. Latent-safe: the fire path contains its own telemetry, so a
                    // drain reaches here only on something genuinely unexpected.
                    LogMessages.SchedulerDrainFaulted(_logger, exception);
                }

                Rearm();
            }
            finally
            {
                Interlocked.Exchange(ref _processing, 0);
            }

            // Loop: if a caller set the flag while we were draining or re-arming, drain again.
        }
    }

    /// <summary>Fires every currently-due entry, earliest first, until none remain.</summary>
    private async ValueTask DrainAsync()
    {
        DrainFaultInjection?.Invoke();
        while (!_stopped)
        {
            var options = _options.CurrentValue.Scheduler;
            if (!options.Enabled)
                break;
            TimerTable? dueTable = null;
            TimerEntry? dueEntry = null;
            lock (_lock)
            {
                // Due within FireTolerance counts as due. A platform timer routinely wakes a
                // fraction of a millisecond early (and Change truncates the delay it was given to
                // whole milliseconds, which is another millisecond of it), so the alternative to
                // firing here is re-arming on the remainder — and a remainder that small cannot be
                // waited for, only spun on. Firing is what ends the loop.
                var cutoff = _time.GetUtcNow() + FireTolerance;
                foreach (var table in _tables.Values)
                {
                    foreach (var entry in table.Entries.Values)
                    {
                        if (entry.Due <= cutoff && (dueEntry is null || entry.Due < dueEntry.Due))
                        {
                            dueTable = table;
                            dueEntry = entry;
                        }
                    }
                }
            }

            if (dueEntry is null)
            {
                LogMessages.SchedulerNothingDue(_logger, EarliestDelayMillis());
                break;
            }

            LogMessages.SchedulerFiring(_logger, dueTable!.Schema.Name);

            // Never fire while holding the state lock: the fire takes the engine's write lock, and
            // committing threads inside that lock call OnCommit, which takes the state lock —
            // holding both here would be a lock-order inversion.
            await FireAsync(dueTable!, dueEntry, options.OverrunPolicy).ConfigureAwait(false);
        }
    }

    private async ValueTask FireAsync(TimerTable table, TimerEntry entry, SchedulerOverrunPolicy policy)
    {
        var generation = entry.Generation;
        var reducerName = table.Schema.Scheduled!;

        // Every telemetry interaction is contained, so none can propagate out of the fire, skip the
        // reschedule (leaving the timer's Due un-advanced, which would then re-fire in a hot loop)
        // or fault the drain. Telemetry must never affect dispatch — a metric or span export that
        // throws (an OTEL exporter in a bad state, a meter disposed under load) is swallowed and
        // logged (EventId 1312), and the reschedule always runs.
        Activity? tick = null;
        SafeTelemetry(() => tick = _engine.Telemetry?.StartSchedulerTick(reducerName));
        var started = Stopwatch.GetTimestamp();
        var failed = false;
        try
        {
            try
            {
                // The engine's log decides: a shipped log's fire awaits its durability rather than
                // hold this drain's thread through a round trip to the storage; a local log's holds
                // it as it always has, and then the whole drain stays synchronous.
                if (_engine.AsyncCommit)
                    await _host.CallScheduledAsync(table.Schema, entry.Key, entry.Row, deleteOnFire: entry.Interval is null).ConfigureAwait(false);
                else
                    _host.CallScheduled(table.Schema, entry.Key, entry.Row, deleteOnFire: entry.Interval is null);
            }
            catch (Exception exception)
            {
                failed = true;
                SafeTelemetry(() => tick?.SetStatus(ActivityStatusCode.Error, exception.Message));
                LogMessages.TickFailed(_logger, reducerName, exception);
            }

            SafeTelemetry(() => _engine.Telemetry?.RecordSchedulerTick(reducerName, Stopwatch.GetElapsedTime(started).TotalMilliseconds));

            lock (_lock)
            {
                // A successful one-shot removed its own row — the observer already dropped the entry.
                // A commit during the fire that rewrote this timer bumped the generation and owns the
                // schedule now. Either way there is nothing left to reschedule here.
                if (!table.Entries.TryGetValue(entry.Key, out var current)
                    || !ReferenceEquals(current, entry)
                    || current.Generation != generation)
                {
                    return;
                }

                if (entry.Interval is not { } interval)
                {
                    // A one-shot whose fire aborted: the row survives (nothing committed), but
                    // retrying on a hot loop would re-fail forever. Drop it from the pending set;
                    // the row is still data, so a restart re-arms it.
                    table.Entries.Remove(entry.Key);
                    return;
                }

                var now = _time.GetUtcNow();
                if (!failed && entry.CatchUpRemaining > 0)
                {
                    entry.CatchUpRemaining--;
                    entry.Due = now;
                    return;
                }

                entry.CatchUpRemaining = 0;
                var next = entry.Due + interval;
                if (next <= now)
                {
                    var missed = (now - entry.Due).Ticks / interval.Ticks;
                    SafeTelemetry(() => _engine.Telemetry?.RecordSchedulerOverrun(reducerName));
                    LogMessages.Overrun(_logger, reducerName, missed, policy);
                    entry.Due = policy switch
                    {
                        SchedulerOverrunPolicy.RunImmediately => next,
                        SchedulerOverrunPolicy.Coalesce => now,
                        _ => now + interval,
                    };
                }
                else
                {
                    entry.Due = next;
                }

                LogMessages.SchedulerRescheduled(_logger, reducerName, (entry.Due - now).TotalMilliseconds, interval.TotalMilliseconds);
            }
        }
        finally
        {
            SafeTelemetry(() => tick?.Dispose());
        }
    }

    /// <summary>Runs one telemetry interaction, swallowing and logging any fault so it never reaches dispatch.</summary>
    private void SafeTelemetry(Action telemetry)
    {
        try
        {
            telemetry();
        }
        catch (Exception exception)
        {
            LogMessages.SchedulerTelemetryFaulted(_logger, exception);
        }
    }

    private void Rearm()
    {
        if (_stopped)
            return;

        // While disabled the timer stays unarmed — re-arming an overdue entry would spin the
        // fire/skip loop. The options-reload subscription re-arms when the scheduler comes back.
        if (!_options.CurrentValue.Scheduler.Enabled)
            return;
        lock (_lock)
        {
            DateTimeOffset? earliest = null;
            foreach (var table in _tables.Values)
            {
                foreach (var entry in table.Entries.Values)
                {
                    if (earliest is null || entry.Due < earliest)
                        earliest = entry.Due;
                }
            }

            if (earliest is null)
                return;
            var delay = earliest.Value - _time.GetUtcNow();
            if (delay <= FireTolerance)
            {
                // Never re-arm for a residual the drain would accept as due. Below the tolerance
                // there is nothing left to wait for: arm zero, and the drain fires. This is what
                // stops the hot re-arm spin — a timer wakes a hair early, the drain finds nothing
                // due, and the residual is re-armed, waking early again on a smaller one, tens of
                // times a second until the due time finally passes.
                //
                // Rounding the delay *up* to the platform resolution stops that spin too, and used
                // to: the floor was 16ms. But it buys the quiet by making every short wait long.
                // On Windows the timer quantum is 15.625ms, so a 16ms re-arm rounds to two quanta
                // — a measured ~30.7ms median. Against a 16.67ms interval that is an overrun on
                // every other fire, invented after the tick returned and charged to it (#154).
                // Firing early costs a fraction of a millisecond of accuracy; waiting cost half
                // the cadence.
                delay = TimeSpan.Zero;
            }

            LogMessages.SchedulerRearmed(_logger, delay.TotalMilliseconds);
            _timer?.Change(delay, Timeout.InfiniteTimeSpan);
        }
    }

    /// <summary>Milliseconds until the earliest pending fire, or <c>-1</c> when nothing is pending. Caller holds <see cref="_lock"/>.</summary>
    private double EarliestDelayMillis()
    {
        DateTimeOffset? earliest = null;
        foreach (var table in _tables.Values)
        {
            foreach (var entry in table.Entries.Values)
            {
                if (earliest is null || entry.Due < earliest)
                    earliest = entry.Due;
            }
        }

        return earliest is null ? -1 : (earliest.Value - _time.GetUtcNow()).TotalMilliseconds;
    }

    private TimerEntry RecoveredEntry(
        TimerTable table,
        RowKey key,
        byte[] row,
        DateTimeOffset anchor,
        DateTimeOffset now,
        SchedulerCatchUp catchUp)
    {
        var schedule = ReadScheduleAt(table.Schema, table.ScheduleAtIndex, row);
        if (!schedule.IsInterval)
        {
            // An overdue instant simply fires promptly; firing once is what a one-shot means.
            return new TimerEntry(key, row) { Due = schedule.DueAt.ToDateTimeOffset() };
        }

        // Repeating timers persist no per-fire bookkeeping, so downtime is measured from the
        // recovered log's tail: the moment the world last moved. Not overdue means the cadence
        // resumes from that anchor; overdue fires once (FireOnce) or once per missed interval
        // (CatchUpAll), then resumes from now.
        var interval = ClampInterval(schedule.Every);
        var due = anchor + interval;
        var catchUpRemaining = 0;
        if (due <= now)
        {
            var missed = 1 + ((now - due).Ticks / interval.Ticks);
            var fires = catchUp == SchedulerCatchUp.CatchUpAll ? missed : 1;
            due = now;
            catchUpRemaining = (int)Math.Min(fires - 1, int.MaxValue);
        }

        return new TimerEntry(key, row)
        {
            Interval = interval,
            Due = due,
            CatchUpRemaining = catchUpRemaining,
        };
    }

    private static int ScheduleAtIndexOf(TableSchema schema)
    {
        for (var i = 0; i < schema.Columns.Count; i++)
        {
            if (schema.Columns[i].Kind == ColumnKind.ScheduleAt)
                return i;
        }

        throw new InvalidOperationException($"Table '{schema.Name}' has no ScheduleAt column.");
    }

    private static ScheduleAt ReadScheduleAt(TableSchema schema, int columnIndex, ReadOnlySpan<byte> row)
    {
        var reader = new RowReader(row);
        for (var i = 0; i < columnIndex; i++)
        {
            switch (schema.Columns[i].Kind)
            {
                case ColumnKind.Bool or ColumnKind.Int8 or ColumnKind.UInt8:
                    _ = reader.ReadUInt8();
                    break;
                case ColumnKind.Int16 or ColumnKind.UInt16:
                    _ = reader.ReadUInt16();
                    break;
                case ColumnKind.Int32 or ColumnKind.UInt32 or ColumnKind.Float32:
                    _ = reader.ReadUInt32();
                    break;
                case ColumnKind.Int64 or ColumnKind.UInt64 or ColumnKind.Float64 or ColumnKind.Timestamp:
                    _ = reader.ReadUInt64();
                    break;
                case ColumnKind.Identity:
                    _ = reader.ReadIdentity();
                    break;
                case ColumnKind.String:
                    _ = reader.ReadString();
                    break;
                case ColumnKind.Bytes:
                    _ = reader.ReadBytes();
                    break;
                case ColumnKind.ScheduleAt:
                    _ = reader.ReadScheduleAt();
                    break;
                default:
                    // Every ColumnKind must advance the reader, or the columns after it read from
                    // the wrong offset and the ScheduleAt at the end decodes as garbage — silently,
                    // with no fire and no error. A kind this switch does not handle (a future 17th)
                    // must fail loudly here rather than mis-time every timer on the table.
                    throw new NotSupportedException(
                        $"Table '{schema.Name}': column '{schema.Columns[i].Name}' has kind {schema.Columns[i].Kind}, "
                        + "which the scheduler's ScheduleAt walk does not handle; the timer cadence cannot be read.");
            }
        }

        return reader.ReadScheduleAt();
    }

    private static TimeSpan ClampInterval(TimeSpan every) =>
        every > TimeSpan.Zero ? every : TimeSpan.FromMilliseconds(1);

    private sealed class TimerTable(TableSchema schema, int scheduleAtIndex)
    {
        public TableSchema Schema { get; } = schema;

        public int ScheduleAtIndex { get; } = scheduleAtIndex;

        public Dictionary<RowKey, TimerEntry> Entries { get; } = [];
    }

    private sealed class TimerEntry(RowKey key, byte[] row)
    {
        public RowKey Key { get; } = key;

        public byte[] Row { get; set; } = row;

        public TimeSpan? Interval { get; set; }

        public DateTimeOffset Due { get; set; }

        public int CatchUpRemaining { get; set; }

        public int Generation { get; set; }
    }

    private static class LogMessages
    {
        private static readonly Action<ILogger, string, long, SchedulerOverrunPolicy, Exception?> OverrunMessage =
            LoggerMessage.Define<string, long, SchedulerOverrunPolicy>(
                LogLevel.Warning,
                new EventId(1301, "SchedulerOverrun"),
                "Scheduled reducer '{Reducer}' overran its interval by {Missed} fire(s); applying Scheduler:OverrunPolicy {Policy}.");

        public static void Overrun(ILogger logger, string reducer, long missed, SchedulerOverrunPolicy policy) =>
            OverrunMessage(logger, reducer, missed, policy, null);

        private static readonly Action<ILogger, string, Exception?> TickFailedMessage =
            LoggerMessage.Define<string>(
                LogLevel.Error,
                new EventId(1302, "SchedulerTickFailed"),
                "Scheduled reducer '{Reducer}' threw; the tick aborted with nothing appended.");

        public static void TickFailed(ILogger logger, string reducer, Exception failure) =>
            TickFailedMessage(logger, reducer, failure);

        private static readonly Action<ILogger, int, int, DateTimeOffset, DateTimeOffset, Exception?> SchedulerStartedMessage =
            LoggerMessage.Define<int, int, DateTimeOffset, DateTimeOffset>(
                LogLevel.Information,
                new EventId(1303, "SchedulerStarted"),
                "Scheduler started: {Timers} timer(s) across {Tables} scheduled table(s); downtime anchor {Anchor}, now {Now}.");

        public static void SchedulerStarted(ILogger logger, int timers, int tables, DateTimeOffset anchor, DateTimeOffset now) =>
            SchedulerStartedMessage(logger, timers, tables, anchor, now, null);

        private static readonly Action<ILogger, string, string, int, Exception?> SchedulerTableRegisteredMessage =
            LoggerMessage.Define<string, string, int>(
                LogLevel.Debug,
                new EventId(1304, "SchedulerTableRegistered"),
                "Scheduled table '{Table}' (reducer '{Reducer}') registered {Timers} timer(s) at start.");

        public static void SchedulerTableRegistered(ILogger logger, string table, string reducer, int timers) =>
            SchedulerTableRegisteredMessage(logger, table, reducer, timers, null);

        private static readonly Action<ILogger, string, double, double, int, Exception?> SchedulerEntryRegisteredMessage =
            LoggerMessage.Define<string, double, double, int>(
                LogLevel.Debug,
                new EventId(1305, "SchedulerEntryRegistered"),
                "Timer on '{Table}': first fire in {DueInMs}ms, interval {IntervalMs}ms (-1 = one-shot), catch-up {CatchUp}.");

        public static void SchedulerEntryRegistered(ILogger logger, string table, double dueInMs, double intervalMs, int catchUp) =>
            SchedulerEntryRegisteredMessage(logger, table, dueInMs, intervalMs, catchUp, null);

        private static readonly Action<ILogger, string, Exception?> SchedulerFiringMessage =
            LoggerMessage.Define<string>(
                LogLevel.Debug,
                new EventId(1306, "SchedulerFiring"),
                "Scheduler firing the due timer on '{Table}'.");

        public static void SchedulerFiring(ILogger logger, string table) =>
            SchedulerFiringMessage(logger, table, null);

        private static readonly Action<ILogger, double, Exception?> SchedulerNothingDueMessage =
            LoggerMessage.Define<double>(
                LogLevel.Debug,
                new EventId(1307, "SchedulerNothingDue"),
                "Scheduler drain found nothing due; earliest pending fire in {EarliestMs}ms (-1 = no timers pending).");

        public static void SchedulerNothingDue(ILogger logger, double earliestMs) =>
            SchedulerNothingDueMessage(logger, earliestMs, null);

        private static readonly Action<ILogger, double, Exception?> SchedulerRearmedMessage =
            LoggerMessage.Define<double>(
                LogLevel.Debug,
                new EventId(1308, "SchedulerRearmed"),
                "Scheduler re-armed its timer to fire in {DelayMs}ms.");

        public static void SchedulerRearmed(ILogger logger, double delayMs) =>
            SchedulerRearmedMessage(logger, delayMs, null);

        private static readonly Action<ILogger, string, double, double, Exception?> SchedulerRescheduledMessage =
            LoggerMessage.Define<string, double, double>(
                LogLevel.Debug,
                new EventId(1309, "SchedulerRescheduled"),
                "Timer '{Reducer}' rescheduled its next fire to {NextInMs}ms out (interval {IntervalMs}ms).");

        public static void SchedulerRescheduled(ILogger logger, string reducer, double nextInMs, double intervalMs) =>
            SchedulerRescheduledMessage(logger, reducer, nextInMs, intervalMs, null);

        private static readonly Action<ILogger, double, Exception?> SchedulerStopAbandonedFireMessage =
            LoggerMessage.Define<double>(
                LogLevel.Warning,
                new EventId(1313, "SchedulerStopAbandonedFire"),
                "The scheduler stopped with a fire still in flight after {Seconds}s; it is abandoned rather than waited for, " +
                "and the engine refuses its commit if it arrives after the drain.");

        public static void SchedulerStopAbandonedFire(ILogger logger, double seconds) =>
            SchedulerStopAbandonedFireMessage(logger, seconds, null);

        private static readonly Action<ILogger, Exception?> SchedulerDrainReenteredMessage =
            LoggerMessage.Define(
                LogLevel.Debug,
                new EventId(1310, "SchedulerDrainReentered"),
                "A scheduler drain re-entered while one was already running and returned; the in-flight drain will re-arm.");

        public static void SchedulerDrainReentered(ILogger logger) =>
            SchedulerDrainReenteredMessage(logger, null);

        private static readonly Action<ILogger, Exception?> SchedulerDrainFaultedMessage =
            LoggerMessage.Define(
                LogLevel.Error,
                new EventId(1311, "SchedulerDrainFaulted"),
                "A scheduler drain threw; it was swallowed and the timer re-armed so one bad tick does not wedge every timer. See the exception.");

        public static void SchedulerDrainFaulted(ILogger logger, Exception exception) =>
            SchedulerDrainFaultedMessage(logger, exception);

        private static readonly Action<ILogger, Exception?> SchedulerTelemetryFaultedMessage =
            LoggerMessage.Define(
                LogLevel.Error,
                new EventId(1312, "SchedulerTelemetryFaulted"),
                "A scheduler telemetry call threw and was ignored so it could not affect dispatch. See the exception.");

        public static void SchedulerTelemetryFaulted(ILogger logger, Exception exception) =>
            SchedulerTelemetryFaultedMessage(logger, exception);
    }
}
