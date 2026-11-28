using System.Collections.Concurrent;

namespace MelangeDB.Server;

/// <summary>
/// A test seam: holds the delta lane of every connection authenticated as one identity, so the
/// frames committed meanwhile wait in its queue exactly as they would behind a slow socket. That is
/// the send window conflation merges in (road-to-0.6 phase 37), made deterministic for tests and
/// for the conformance corpus's recording. Control frames, call results and initial-set chunks
/// keep flowing. Keyed by identity rather than by connection so it reaches a cluster shard node's
/// upstream session for a player as readily as a single node's socket. Costs a production send
/// loop one volatile read per delta while nothing is held.
/// </summary>
internal static class DeltaLaneHold
{
    private static readonly ConcurrentDictionary<Identity, ConcurrentDictionary<MelangeSocketConnection, byte>> Held = new();
    private static int _holds;

    /// <summary>Holds <paramref name="identity"/>'s delta lanes until the returned handle is disposed, which wakes them.</summary>
    public static IDisposable Hold(Identity identity)
    {
        if (!Held.TryAdd(identity, new ConcurrentDictionary<MelangeSocketConnection, byte>()))
            throw new InvalidOperationException($"Identity {identity} is already held.");
        Interlocked.Increment(ref _holds);
        return new Release(identity);
    }

    /// <summary>Whether <paramref name="connection"/>'s delta lane is held; records it to be woken on release.</summary>
    internal static bool IsHeld(MelangeSocketConnection connection)
    {
        if (Volatile.Read(ref _holds) == 0 || !Held.TryGetValue(connection.Caller, out var parked))
            return false;
        parked.TryAdd(connection, 0);
        return true;
    }

    private sealed class Release(Identity identity) : IDisposable
    {
        private int _disposed;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
                return;
            if (Held.TryRemove(identity, out var parked))
            {
                Interlocked.Decrement(ref _holds);
                foreach (var connection in parked.Keys)
                    connection.Wake();
            }
        }
    }
}
