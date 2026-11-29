using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace MelangeDB.Core;

/// <summary>
/// What the cluster adds to <c>melange-log</c> on a shard node whose shards are in storage elsewhere:
/// the shard engines' logs, which the node's own engine says nothing about.
/// </summary>
internal interface IShardLogHealth
{
    /// <summary>What is wrong with the shards' logs, or null when nothing is. <c>Unhealthy</c> when a shard here is not being served.</summary>
    (bool Unhealthy, string Description)? Check();
}

/// <summary>
/// The <c>melange-log</c> health check: unhealthy when the commit log cannot accept appends —
/// before startup completes, after an append failure (disk full being the realistic case)
/// poisoned the log, or after the hot store failed to apply a committed record, which closes the
/// engine to writes the same way. A poisoned log rejects every append until restart, so surfacing it through
/// the host's health endpoint is what turns a silent write outage into a rotated pod.
/// </summary>
internal sealed class MelangeLogHealthCheck : IHealthCheck
{
    private readonly IServiceProvider _provider;
    private readonly MelangeDbRuntimeState _state;

    public MelangeLogHealthCheck(IServiceProvider provider, MelangeDbRuntimeState state)
    {
        _provider = provider;
        _state = state;
    }

    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        if (!_state.Started)
            return Task.FromResult(HealthCheckResult.Unhealthy("MelangeDB has not started; the commit log is not open."));

        var engine = (MelangeEngine)_provider.GetService(typeof(MelangeEngine))!;
        if (engine.LogFailure is { } failure)
        {
            return Task.FromResult(HealthCheckResult.Unhealthy(
                "The commit log is poisoned and rejects appends until restart (unwritable or out of disk).",
                failure));
        }

        if (engine.ProjectionFailure is { } projection)
        {
            return Task.FromResult(HealthCheckResult.Unhealthy(
                "Applying a committed record to the hot store failed, so this database refuses writes until restart " +
                "(EventId 1517; a restart rebuilds the store from the commit log).",
                projection));
        }

        if (_provider.GetService(typeof(IShardLogHealth)) is IShardLogHealth shards && shards.Check() is { } trouble)
        {
            return Task.FromResult(trouble.Unhealthy
                ? HealthCheckResult.Unhealthy(trouble.Description)
                : HealthCheckResult.Degraded(trouble.Description));
        }

        return Task.FromResult(HealthCheckResult.Healthy($"Commit log writable at LSN {engine.Log.HeadLsn}."));
    }
}
