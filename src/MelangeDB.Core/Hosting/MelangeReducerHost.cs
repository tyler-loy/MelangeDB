using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace MelangeDB.Core;

/// <summary>
/// Dispatches reducer calls through the generated registry: decode and validate the arguments
/// first — a rejected call opens no transaction and appends nothing — then resolve the reducer
/// class from a fresh DI scope and invoke the body as one transaction. One call, one scope, so
/// constructor-injected scoped services live exactly as long as the invocation. Client-originated
/// calls (<see cref="CallSource.Client"/>) additionally pass the rate limiter and the reducer's
/// authorization policy, both before any transaction opens.
/// </summary>
public sealed class MelangeReducerHost
{
    private static readonly ValidationOptions ScheduledValidation = new()
    {
        RejectNonFiniteFloats = false,
        MaxStringLength = int.MaxValue,
        MaxCollectionLength = int.MaxValue,
    };

    private readonly MelangeEngine _engine;
    private readonly ReducerRegistry _registry;
    private readonly IServiceScopeFactory _scopes;
    private readonly IOptionsMonitor<MelangeDbOptions> _options;
    private readonly ReducerRateLimiter _rateLimiter;
    private readonly HashSet<string> _scheduledReducers;
    private volatile bool _stopping;

    public MelangeReducerHost(
        MelangeEngine engine,
        ReducerRegistry registry,
        IServiceScopeFactory scopes,
        IOptionsMonitor<MelangeDbOptions> options,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(engine);
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(scopes);
        ArgumentNullException.ThrowIfNull(options);
        _engine = engine;
        _registry = registry;
        _scopes = scopes;
        _options = options;
        _rateLimiter = new ReducerRateLimiter(timeProvider ?? TimeProvider.System);
        _scheduledReducers = engine.Schema.Tables
            .Where(table => table.Scheduled is not null)
            .Select(table => table.Scheduled!)
            .ToHashSet(StringComparer.Ordinal);
    }

    /// <summary>The registered reducers.</summary>
    public IReadOnlyList<ReducerDescriptor> Reducers => _registry.Reducers;

    /// <summary>
    /// The unpoliced-reducer report: every client-callable reducer with no authorization policy.
    /// Empty is the goal; <c>Policies:UnpolicedReducerReport</c> decides what a non-empty report
    /// does at startup.
    /// </summary>
    public IReadOnlyList<string> UnpolicedReducers =>
        _registry.Reducers
            .Where(descriptor => descriptor.Kind == ReducerKind.Standard
                && descriptor.Policy is null
                && !_scheduledReducers.Contains(descriptor.Name))
            .Select(descriptor => descriptor.Name)
            .ToArray();

    /// <summary>Encodes <paramref name="arguments"/> and dispatches — the in-process convenience path.</summary>
    public ulong Call(string reducerName, Identity caller, params object?[] arguments) =>
        Call(reducerName, caller, ConnectionId.None, ArgsCodec.Encode(arguments));

    /// <summary>
    /// Dispatches a reducer call from already-encoded arguments — the path a transport uses.
    /// Arguments are decoded and validated against the declared parameter types before any
    /// transaction opens; a <see cref="ReducerArgumentException"/> means nothing happened.
    /// <paramref name="parentContext"/> carries a caller-propagated trace context
    /// (<c>traceparent</c> on the wire) so the reducer span parents to the client's trace.
    /// <paramref name="source"/> marks client-originated calls, which are rate limited, policy
    /// checked, and refused for non-<see cref="ReducerKind.Standard"/> reducers — each before a
    /// transaction opens.
    /// </summary>
    public ulong Call(
        string reducerName,
        Identity caller,
        ConnectionId connectionId,
        ReadOnlyMemory<byte> encodedArguments,
        System.Diagnostics.ActivityContext parentContext = default,
        CallSource source = default,
        CallerClaims? claims = null)
    {
        var (descriptor, options) = Admit(reducerName, caller, encodedArguments, source);
        using var scope = _scopes.CreateScope();
        if (source.ClientOriginated)
            Authorize(descriptor, caller, source, options.Policies, scope.ServiceProvider);
        var instance = scope.ServiceProvider.GetRequiredService(descriptor.ReducerClass);
        var validation = options.Validation;
        return _engine.Invoke(
            descriptor.Name,
            caller,
            encodedArguments,
            context =>
            {
                var reader = new ReducerArgsReader(encodedArguments.Span, validation);
                descriptor.Invoke(instance, context, ref reader);
            },
            connectionId,
            parentContext,
            descriptor.Isolation,
            claims);
    }

    /// <summary>
    /// <see cref="Call(string, Identity, ConnectionId, ReadOnlyMemory{byte}, System.Diagnostics.ActivityContext, CallSource, CallerClaims?)"/>
    /// without holding a thread while the commit becomes durable (road-to-0.7 phase 41): the same
    /// validation, rate limit, policy and body, run synchronously on the calling thread, then the
    /// durability wait awaited. The DI scope is disposed after the await, so scoped services live
    /// exactly as long as the call, as they do for the synchronous overload.
    /// </summary>
    public async ValueTask<ulong> CallAsync(
        string reducerName,
        Identity caller,
        ConnectionId connectionId,
        ReadOnlyMemory<byte> encodedArguments,
        System.Diagnostics.ActivityContext parentContext = default,
        CallSource source = default,
        CallerClaims? claims = null)
    {
        var (descriptor, options) = Admit(reducerName, caller, encodedArguments, source);
        await using var scope = _scopes.CreateAsyncScope();
        if (source.ClientOriginated)
            Authorize(descriptor, caller, source, options.Policies, scope.ServiceProvider);
        var instance = scope.ServiceProvider.GetRequiredService(descriptor.ReducerClass);
        var validation = options.Validation;
        return await _engine.InvokeAsync(
            descriptor.Name,
            caller,
            encodedArguments,
            context =>
            {
                var reader = new ReducerArgsReader(encodedArguments.Span, validation);
                descriptor.Invoke(instance, context, ref reader);
            },
            connectionId,
            parentContext,
            descriptor.Isolation,
            claims).ConfigureAwait(false);
    }

    /// <summary>
    /// Everything a call passes before a scope or a transaction exists: shutdown, the reducer's
    /// name and kind, the rate limit, and the arguments' validation.
    /// </summary>
    private (ReducerDescriptor Descriptor, MelangeDbOptions Options) Admit(
        string reducerName,
        Identity caller,
        ReadOnlyMemory<byte> encodedArguments,
        CallSource source)
    {
        if (_stopping)
            throw new InvalidOperationException("MelangeDB is shutting down; no further reducer calls are accepted.");

        var descriptor = _registry.Get(reducerName);
        var options = _options.CurrentValue;
        if (source.ClientOriginated)
        {
            // Lifecycle and scheduled reducers are not client-callable — a client must not be
            // able to force a world tick. Answering "unknown" rather than "forbidden" keeps
            // their existence unconfirmed.
            if (descriptor.Kind != ReducerKind.Standard || _scheduledReducers.Contains(descriptor.Name))
                throw new UnknownReducerException(reducerName, nameof(reducerName));

            if (options.RateLimit.Enabled && !_rateLimiter.TryAcquire(caller, descriptor.Name, options.RateLimit))
            {
                _engine.Telemetry?.RecordRateLimited(descriptor.Name);
                throw new RateLimitedException(
                    $"Reducer '{descriptor.Name}' is over its rate limit for this identity (RateLimit:*); the call opened no transaction.");
            }
        }

        var validation = options.Validation;

        // The pre-transaction pass: decode and discard. Anything malformed, non-finite, over-long,
        // or out of range is rejected here, before a scope, a transaction, or a log record exists.
        var validator = new ReducerArgsReader(encodedArguments.Span, validation);
        descriptor.Validate(ref validator);
        return (descriptor, options);
    }

    internal void SignalStopping() => _stopping = true;

    /// <summary>Whether graceful shutdown has begun; lifecycle and scheduled fires check this.</summary>
    public bool IsStopping => _stopping;

    /// <summary>
    /// Dispatches one scheduled fire: the timer row travels as the encoded argument (so the log's
    /// audit metadata carries it), the generated invoker decodes it through the table's codec, and
    /// a one-shot timer's row is deleted inside the same transaction — the fire and its
    /// consumption are one commit. Internal dispatch: no rate limit, no policy, no client caps.
    /// </summary>
    internal ulong CallScheduled(TableSchema timerTable, RowKey timerKey, byte[] timerRow, bool deleteOnFire)
    {
        if (_stopping)
            return 0;
        var descriptor = _registry.Get(timerTable.Scheduled!);
        var encodedArguments = ArgsCodec.Encode([timerRow]);
        using var scope = _scopes.CreateScope();
        var instance = scope.ServiceProvider.GetRequiredService(descriptor.ReducerClass);
        return _engine.Invoke(
            descriptor.Name,
            MelangeScheduler.Caller,
            encodedArguments,
            context =>
            {
                var reader = new ReducerArgsReader(encodedArguments, ScheduledValidation);
                descriptor.Invoke(instance, context, ref reader);
                if (deleteOnFire)
                    ((TransactionDb)context.Db).DeleteExisting(timerTable, timerKey);
            },
            ConnectionId.None,
            parentContext: default,
            descriptor.Isolation);
    }

    /// <summary>
    /// <see cref="CallScheduled"/> without holding the scheduler's thread while the commit becomes
    /// durable: the scheduler takes it on a shipped log (road-to-0.7 phase 41, decision 6). The same
    /// body and one-shot consumption; the DI scope lives until the commit is durable.
    /// </summary>
    internal async ValueTask<ulong> CallScheduledAsync(TableSchema timerTable, RowKey timerKey, byte[] timerRow, bool deleteOnFire)
    {
        if (_stopping)
            return 0;
        var descriptor = _registry.Get(timerTable.Scheduled!);
        var encodedArguments = ArgsCodec.Encode([timerRow]);
        await using var scope = _scopes.CreateAsyncScope();
        var instance = scope.ServiceProvider.GetRequiredService(descriptor.ReducerClass);
        return await _engine.InvokeAsync(
            descriptor.Name,
            MelangeScheduler.Caller,
            encodedArguments,
            context =>
            {
                var reader = new ReducerArgsReader(encodedArguments, ScheduledValidation);
                descriptor.Invoke(instance, context, ref reader);
                if (deleteOnFire)
                    ((TransactionDb)context.Db).DeleteExisting(timerTable, timerKey);
            },
            ConnectionId.None,
            parentContext: default,
            descriptor.Isolation).ConfigureAwait(false);
    }

    private void Authorize(
        ReducerDescriptor descriptor,
        Identity caller,
        CallSource source,
        PoliciesOptions policies,
        IServiceProvider services) =>
        CallAuthorization.Authorize(_engine, "Reducer", descriptor.Name, descriptor.Policy, caller, source, policies, services);
}
