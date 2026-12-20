using Azure.Identity;
using Azure.Storage.Files.Shares;
using Azure.Storage.Files.Shares.Models;
using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Storage.AzureBlob.Tests;

/// <summary>
/// A real Azure Files share in place of the in-memory one, for a run by hand. Set
/// <c>MELANGE_TEST_AZURE_FILES_URI</c> to the account's file endpoint (<c>DefaultAzureCredential</c>
/// signs in, with <see cref="ShareTokenIntent.Backup"/>), or <c>MELANGE_TEST_AZURE_FILES_CONNECTION</c>
/// to a connection string; and <c>MELANGE_TEST_AZURE_FILES_SHARE</c> to an SMB share that exists
/// (default <c>melange-tests</c>). Each test works under a directory of its own and leaves it behind,
/// so use a share kept for testing.
/// </summary>
internal static class FilesTestShare
{
    public static string? Endpoint { get; } =
        Environment.GetEnvironmentVariable("MELANGE_TEST_AZURE_FILES_URI") is { Length: > 0 } uri ? uri : null;

    public static string? ConnectionString { get; } =
        Environment.GetEnvironmentVariable("MELANGE_TEST_AZURE_FILES_CONNECTION") is { Length: > 0 } connection ? connection : null;

    public static string ShareName { get; } =
        Environment.GetEnvironmentVariable("MELANGE_TEST_AZURE_FILES_SHARE") is { Length: > 0 } share ? share : "melange-tests";

    /// <summary>Whether the tests run against a real share.</summary>
    public static bool Real => Endpoint is not null || ConnectionString is not null;

    /// <summary>A client of its own on the real share, with the SDK's retrying off as the driver has it.</summary>
    public static IShareFiles Create()
    {
        var options = new ShareClientOptions();
        options.Retry.MaxRetries = 0;
        if (Endpoint is not null)
            options.ShareTokenIntent = ShareTokenIntent.Backup;
        var share = Endpoint is not null
            ? new ShareClient(new Uri($"{Endpoint.TrimEnd('/')}/{ShareName}"), new DefaultAzureCredential(), options)
            : new ShareClient(ConnectionString, ShareName, options);
        return new ShareFilesClient(share);
    }

    /// <summary>The settings that name the real share, for a storage made the public way.</summary>
    public static void Configure(AzureFilesShardStorageOptions settings)
    {
        settings.ServiceUri = Endpoint ?? "";
        settings.ConnectionString = Endpoint is null ? ConnectionString ?? "" : "";
        settings.Share = ShareName;
    }
}

/// <summary>
/// A test's Azure Files nodes: one share (in memory unless <see cref="FilesTestShare.Real"/>), a
/// directory of the test's own in it, a working directory per node, and the checks and faults under
/// each.
/// </summary>
internal sealed class FilesCluster : IDisposable
{
    private readonly List<Node> _nodes = [];

    // On a real share every test works under a directory of its own; in memory the share is the test's.
    private readonly string _isolation = FilesTestShare.Real ? "t" + Guid.NewGuid().ToString("N")[..16] : "";

    public FilesCluster()
    {
        Root = System.IO.Directory.CreateTempSubdirectory("melange-azfiles-").FullName;
        Backing = FilesTestShare.Real ? FilesTestShare.Create() : new FakeShare();
    }

    public string Root { get; }

    /// <summary>The share as a test sees it, for looking behind the driver.</summary>
    public IShareFiles Backing { get; }

    /// <summary>The in-memory share, or null on a real one.</summary>
    public FakeShare? Fake => Backing as FakeShare;

    /// <summary>Applied to every node's storage before it is used.</summary>
    public Action<AzureFilesTuning>? Tune { get; set; }

    public int FailureTimeoutMs { get; set; } = 5_000;

    public int MinAppendIntervalMs { get; set; }

    /// <summary>A prefix inside the test's own directory.</summary>
    public string Prefix { get; set; } = "";

    /// <summary>Where this test's prefix is in the share, with a trailing slash, or empty.</summary>
    public string Under => FullPrefix.Length == 0 ? "" : FullPrefix + "/";

    private string FullPrefix => string.Join('/', new[] { _isolation, Prefix.Trim('/') }.Where(static p => p.Length > 0));

    /// <summary>A node's settings, as a host would bind them.</summary>
    public ClusterOptions Options() => new()
    {
        ShardStorage = ShardStorageKind.AzureFiles,
        FailureTimeoutMs = FailureTimeoutMs * AzureCluster.TimeScale,
        AzureFiles =
        {
            Share = FilesTestShare.ShareName,
            Prefix = FullPrefix,
            MinAppendIntervalMs = MinAppendIntervalMs,

            // On a real share every open takes its segments' whole size from the share's capacity.
            SegmentBytes = FilesTestShare.Real ? AzureFilesShardStorage.MinSegmentBytes : new AzureFilesShardStorageOptions().SegmentBytes,
        },
    };

    public Node Node(string name)
    {
        var root = Path.Combine(Root, name);
        var faults = new FaultyShare(FilesTestShare.Real ? FilesTestShare.Create() : Backing);
        var storage = new AzureFilesShardStorage(Options(), null, faults);
        Tune?.Invoke(storage.Tuning);
        var node = new Node(storage, root, Path.Combine(root, "shards"), shareFaults: faults);
        _nodes.Add(node);
        return node;
    }

    /// <summary>Every file under the test's prefix, relative to it.</summary>
    public List<string> Files(string under = "")
    {
        var share = new ShardShare(Backing, TimeSpan.FromSeconds(30), Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance);
        var root = (Under + under).TrimEnd('/');
        return [.. share.ListTree(root).Files.Select(f => f[Under.Length..]).Order(StringComparer.Ordinal)];
    }

    public void Dispose()
    {
        // No call any node made broke the driver's rules, as the requests show them and as the share saw them.
        var broken = _nodes.SelectMany(static n => n.ShareFaults!.Broken).ToList();
        foreach (var node in _nodes)
            node.Dispose();
        try
        {
            System.IO.Directory.Delete(Root, recursive: true);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
        }

        // On a real share the test's directory goes with it; the in-memory share needs nothing.
        if (FilesTestShare.Real)
            ShareCleanup.DeleteTree(Backing, _isolation);

        Assert.Empty(broken);
        Assert.Empty(Fake?.Violations ?? []);
    }
}
