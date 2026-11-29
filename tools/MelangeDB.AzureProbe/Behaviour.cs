using System.Diagnostics;
using System.Text;
using Azure;
using Azure.Storage.Blobs.Models;
using Azure.Storage.Blobs.Specialized;

namespace MelangeDB.AzureProbe;

/// <summary>One behaviour the design relies on: what the emulator did, and what this account did.</summary>
internal sealed record Check(string What, string Expected, string Actual)
{
    public bool Matches => Expected == Actual;
}

internal sealed record TakeoverTimings(Samples Seal, Samples ManifestReplace, double DownloadMegabytesPerSecond);

/// <summary>
/// The phase 39 plan's emulator table, repeated against a real account, plus what a takeover costs.
/// Every create is conditional except the one check that shows why it has to be.
/// </summary>
internal static class Behaviour
{
    private const string Accepted = "accepted";

    public static async Task<IReadOnlyList<Check>> RunAsync(Account account, CancellationToken cancellationToken)
    {
        var checks = new List<Check>();

        async Task Expect(string what, string expected, Func<Task> act)
        {
            string actual;
            try
            {
                account.CountWrite();
                await act();
                actual = Accepted;
            }
            catch (RequestFailedException failed)
            {
                actual = $"{failed.Status} {failed.ErrorCode}";
            }

            checks.Add(new Check(what, expected, actual));
        }

        Task Append(AppendBlobClient blob, long? position) => blob.AppendBlockAsync(
            Bytes("abcd"),
            new AppendBlobAppendBlockOptions
            {
                Conditions = new AppendBlobRequestConditions { IfAppendPositionEqual = position },
            },
            cancellationToken);

        var log = await NewAppendBlobAsync(account, "behaviour/log", cancellationToken);
        await Expect("Create over an existing blob, If-None-Match: *", "409 BlobAlreadyExists",
            () => log.CreateAsync(IfAbsent(), cancellationToken));
        await Expect("Append at the expected position", Accepted, () => Append(log, 0));
        await Expect("Append at a stale position", "412 AppendPositionConditionNotMet", () => Append(log, 0));
        await Expect("Seal", Accepted, () => log.SealAsync(cancellationToken: cancellationToken));
        await Expect("Append after seal, with a position", "409 BlobIsSealed", () => Append(log, 4));
        await Expect("Append after seal, unconditional", "409 BlobIsSealed", () => Append(log, null));
        await Expect("Seal again", Accepted, () => log.SealAsync(cancellationToken: cancellationToken));

        var reset = await NewAppendBlobAsync(account, "behaviour/reset", cancellationToken);
        account.CountWrite();
        await Append(reset, 0);
        account.CountWrite();
        await reset.SealAsync(cancellationToken: cancellationToken);
        await Expect("Unconditional create over a sealed blob (the footgun)", Accepted,
            () => reset.CreateAsync(cancellationToken: cancellationToken));
        var properties = (await reset.GetPropertiesAsync(cancellationToken: cancellationToken)).Value;
        checks.Add(new Check("... which leaves it", "empty and unsealed",
            properties is { ContentLength: 0, IsSealed: false }
                ? "empty and unsealed"
                : $"{properties.ContentLength} bytes, sealed={properties.IsSealed}"));

        var leased = await NewAppendBlobAsync(account, "behaviour/leased", cancellationToken);
        var lease = leased.GetBlobLeaseClient();
        await Expect("Acquire an infinite lease", Accepted,
            () => lease.AcquireAsync(TimeSpan.FromSeconds(-1), cancellationToken: cancellationToken));
        await Expect("Append without the lease ID", "412 LeaseIdMissing", () => Append(leased, 0));
        await Expect("Break the lease", Accepted, () => lease.BreakAsync(TimeSpan.Zero, cancellationToken: cancellationToken));
        await Expect("Append with no lease ID after the break", Accepted, () => Append(leased, 0));

        checks.Add(await RaceAsync(account, cancellationToken));
        checks.Add(await SealUnderLoadAsync(account, cancellationToken));

        var manifest = account.Container.GetBlockBlobClient("behaviour/manifest");
        ETag first = default;
        await Expect("Create the manifest, If-None-Match: *", Accepted, async () => first = (await manifest.UploadAsync(
            Bytes("v1"), new BlobUploadOptions { Conditions = new BlobRequestConditions { IfNoneMatch = ETag.All } }, cancellationToken)).Value.ETag);
        await Expect("Replace it with the current If-Match", Accepted, () => manifest.UploadAsync(
            Bytes("v2"), new BlobUploadOptions { Conditions = new BlobRequestConditions { IfMatch = first } }, cancellationToken));
        await Expect("Replace it with a stale If-Match", "412 ConditionNotMet", () => manifest.UploadAsync(
            Bytes("v3"), new BlobUploadOptions { Conditions = new BlobRequestConditions { IfMatch = first } }, cancellationToken));

        return checks;
    }

    private static async Task<Check> RaceAsync(Account account, CancellationToken cancellationToken)
    {
        const int Rounds = 50;
        var blob = await NewAppendBlobAsync(account, "behaviour/race", cancellationToken);
        var wins = 0;
        var position = 0L;
        for (var round = 0; round < Rounds; round++)
        {
            var at = position;
            var outcomes = await Task.WhenAll(Enumerable.Range(0, 8).Select(async _ =>
            {
                try
                {
                    account.CountWrite();
                    await blob.AppendBlockAsync(
                        Bytes("x"),
                        new AppendBlobAppendBlockOptions { Conditions = new AppendBlobRequestConditions { IfAppendPositionEqual = at } },
                        cancellationToken);
                    return true;
                }
                catch (RequestFailedException)
                {
                    return false;
                }
            }));
            wins += outcomes.Count(static won => won);
            position = (await blob.GetPropertiesAsync(cancellationToken: cancellationToken)).Value.ContentLength;
        }

        return new Check($"8 writers racing for one position, {Rounds} rounds", $"{Rounds} accepted, length {Rounds}",
            $"{wins} accepted, length {position}");
    }

    /// <summary>
    /// The fence itself: writers append while another client seals. Every accepted append must be in
    /// the sealed blob, and nothing may get in afterwards.
    /// </summary>
    private static async Task<Check> SealUnderLoadAsync(Account account, CancellationToken cancellationToken)
    {
        const int Rounds = 20;
        const int Writers = 4;
        var held = 0;
        string? broken = null;
        for (var round = 0; round < Rounds; round++)
        {
            var blob = await NewAppendBlobAsync(account, $"behaviour/fence-{round}", cancellationToken);
            var accepted = 0;
            string? inconclusive = null;
            var writers = Enumerable.Range(0, Writers).Select(_ => Task.Run(
                async () =>
                {
                    while (true)
                    {
                        try
                        {
                            account.CountWrite();
                            await blob.AppendBlockAsync(Bytes("abcd"), cancellationToken: cancellationToken);
                            Interlocked.Increment(ref accepted);
                        }
                        catch (RequestFailedException failed) when (failed.ErrorCode == "BlobIsSealed")
                        {
                            return;
                        }
                        catch (RequestFailedException failed)
                        {
                            // Whether it landed is unknown, so the round can't be judged.
                            Interlocked.CompareExchange(ref inconclusive, $"{failed.Status} {failed.ErrorCode}", null);
                            return;
                        }
                    }
                },
                cancellationToken)).ToList();

            await Task.Delay(TimeSpan.FromMilliseconds(200), cancellationToken);
            account.CountWrite();
            await blob.SealAsync(cancellationToken: cancellationToken);
            var sealedLength = (await blob.GetPropertiesAsync(cancellationToken: cancellationToken)).Value.ContentLength;
            await Task.WhenAll(writers);
            var finalLength = (await blob.GetPropertiesAsync(cancellationToken: cancellationToken)).Value.ContentLength;

            // A reply still on its way when the seal landed counts: by now every writer has stopped.
            if (inconclusive is not null)
                broken ??= $"round {round}: inconclusive, an append failed with {inconclusive}";
            else if (finalLength == accepted * 4L && finalLength == sealedLength)
                held++;
            else
                broken ??= $"round {round}: {accepted} accepted, {sealedLength} bytes at the seal, {finalLength} after";
        }

        return new Check($"Seal while {Writers} writers append, {Rounds} rounds: every accepted append is in the blob",
            $"{Rounds} held", broken ?? $"{held} held");
    }

    public static async Task<TakeoverTimings> TakeoverAsync(Account account, CancellationToken cancellationToken)
    {
        const int Rounds = 100;
        var seal = new Samples();
        var replace = new Samples();
        var manifest = account.Container.GetBlockBlobClient("takeover/manifest");
        account.CountWrite();
        var tag = (await manifest.UploadAsync(new MemoryStream(new byte[2048]), cancellationToken: cancellationToken)).Value.ETag;
        for (var i = 0; i < Rounds; i++)
        {
            var blob = await NewAppendBlobAsync(account, $"takeover/seal-{i}", cancellationToken);
            account.CountWrite();
            var started = Stopwatch.GetTimestamp();
            await blob.SealAsync(cancellationToken: cancellationToken);
            seal.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);

            account.CountWrite();
            started = Stopwatch.GetTimestamp();
            tag = (await manifest.UploadAsync(
                new MemoryStream(new byte[2048]),
                new BlobUploadOptions { Conditions = new BlobRequestConditions { IfMatch = tag } },
                cancellationToken)).Value.ETag;
            replace.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
        }

        // What a new owner downloads: a sealed segment of 256 MiB.
        const int Blocks = 64;
        var block = new byte[4 * 1024 * 1024];
        Random.Shared.NextBytes(block);
        var segment = await NewAppendBlobAsync(account, "takeover/segment", cancellationToken);
        for (var i = 0; i < Blocks; i++)
        {
            account.CountWrite();
            await segment.AppendBlockAsync(new MemoryStream(block, writable: false), cancellationToken: cancellationToken);
        }

        account.CountWrite();
        await segment.SealAsync(cancellationToken: cancellationToken);
        var download = Stopwatch.StartNew();
        await segment.DownloadToAsync(Stream.Null, cancellationToken);
        var rate = Blocks * (double)block.Length / 1_000_000 / download.Elapsed.TotalSeconds;
        await segment.DeleteIfExistsAsync(cancellationToken: cancellationToken);
        return new TakeoverTimings(seal, replace, rate);
    }

    private static AppendBlobCreateOptions IfAbsent() =>
        new() { Conditions = new AppendBlobRequestConditions { IfNoneMatch = ETag.All } };

    private static async Task<AppendBlobClient> NewAppendBlobAsync(Account account, string name, CancellationToken cancellationToken)
    {
        var blob = account.Container.GetAppendBlobClient(name);
        account.CountWrite();
        await blob.CreateAsync(IfAbsent(), cancellationToken);
        return blob;
    }

    private static MemoryStream Bytes(string text) => new(Encoding.ASCII.GetBytes(text), writable: false);
}
