using Azure.Core;
using Azure.Storage.Blobs;
using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Storage.AzureBlob.Tests;

[Table]
public partial struct Item
{
    [PrimaryKey]
    [AutoInc]
    public ulong Id;

    public string Name;
}

/// <summary>
/// A shard node as the storage sees it: a storage of its own and a working directory of its own (or,
/// for the filesystem driver, the directory every node shares).
/// </summary>
internal sealed class Node : IDisposable
{
    private readonly string _root;
    private readonly List<Owner> _owners = [];

    public Node(IShardStorage storage, string root, string shardDataPath, FaultPolicy? faults = null)
    {
        Storage = storage;
        _root = root;
        ShardDataPath = shardDataPath;
        Faults = faults;
    }

    public IShardStorage Storage { get; }

    public AzureBlobShardStorage Azure => (AzureBlobShardStorage)Storage;

    public FaultPolicy? Faults { get; }

    public string ShardDataPath { get; }

    public FsyncPolicy FsyncPolicy { get; set; } = FsyncPolicy.OnCommit;

    public int FsyncIntervalMs { get; set; } = 100;

    public MelangeDbOptions CreateOptions() => new()
    {
        HotStore = { Path = Path.Combine(_root, "hot", Guid.NewGuid().ToString("N")) },
        CommitLog = { FsyncPolicy = FsyncPolicy, FsyncIntervalMs = FsyncIntervalMs },
        Resume = { RetentionWindowSeconds = 0 },
        Telemetry = { Enabled = false },
        Cluster = { ShardDataPath = ShardDataPath },
    };

    /// <summary>Opens the shard under <paramref name="term"/>, as a shard node does.</summary>
    public Owner Open(ulong shard, long term, Action<string>? beforeEngine = null)
    {
        var options = CreateOptions();
        var store = Storage.Open(new ShardStoreRequest { Shard = shard, Term = term, Options = options });
        options.CommitLog.Path = Path.Combine(store.Directory, "log");
        options.CommitLog.Term = term;
        options.Events.DeadLetterPath = Path.Combine(store.Directory, "deadletter");
        Directory.CreateDirectory(options.CommitLog.Path);
        beforeEngine?.Invoke(store.Directory);
        var engine = new MelangeEngine(
            options,
            new SchemaRegistry(new MelangeDB.Generated.MelangeModel().Tables()),
            loggerFactory: null,
            timeProvider: null,
            hotStoreProvider: null,
            originator: 0,
            randomProvider: null,
            warmStartSource: null,
            store);
        var owner = new Owner(engine, store);
        _owners.Add(owner);
        return owner;
    }

    public void Dispose()
    {
        if (Faults is not null)
            Faults.Decide = null;
        foreach (var owner in _owners)
            owner.Dispose();
    }
}

/// <summary>One open shard: its engine and the store under it.</summary>
internal sealed class Owner(MelangeEngine engine, IShardStore store) : IDisposable
{
    private static readonly Identity Caller = Identity.Hash("storage-tests");

    public MelangeEngine Engine { get; } = engine;

    public IShardStore Store { get; } = store;

    public AzureBlobShardStore Azure => (AzureBlobShardStore)Store;

    public string Directory => Store.Directory;

    public ulong Add(string name) => Engine.Invoke("add", Caller, ctx => ctx.Db.Item.Insert(new Item { Name = name }));

    /// <summary>Whether the commit was acknowledged; false when the storage refused it or did not answer.</summary>
    public bool TryAdd(string name)
    {
        try
        {
            Add(name);
            return true;
        }
        catch (InvalidOperationException)
        {
            // Includes CommitOutcomeUnknownException and TransientRejectionException.
            return false;
        }
    }

    public List<string> Names() =>
        [.. Engine.HotStore.Scan(Engine.Schema.Get(typeof(Item)).Id)
            .Select(pair => ((Item)RowSerializer.Deserialize(Engine.Schema.Get(typeof(Item)), pair.Value.Span.ToArray())).Name)
            .Order(StringComparer.Ordinal)];

    /// <summary>A file of the shard written locally and announced, as the cluster writes its cursors.</summary>
    public void Write(string relativePath, string content)
    {
        var path = Path.Combine(Directory, relativePath);
        System.IO.Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        File.WriteAllText(path, content);
        Engine.NotifyFileSaved(path);
    }

    public string? Read(string relativePath)
    {
        var path = Path.Combine(Directory, relativePath);
        return File.Exists(path) ? File.ReadAllText(path) : null;
    }

    public void Dispose() => Engine.Dispose();
}

/// <summary>A test's Azure nodes: one container of its own, a working directory each, and the policy under each.</summary>
internal sealed class AzureCluster : IDisposable
{
    private readonly AzuriteFixture _azurite;
    private readonly List<Node> _nodes = [];
    private readonly string _container = AzuriteFixture.NewContainer();

    public AzureCluster(AzuriteFixture azurite)
    {
        _azurite = azurite;
        azurite.SkipUnlessAvailable();
        Root = System.IO.Directory.CreateTempSubdirectory("melange-azblob-").FullName;
    }

    public string Root { get; }

    /// <summary>CI's slow shared runners stretch the deadlines (<c>MELANGE_TEST_TIME_SCALE</c>); assertions stand.</summary>
    public static int TimeScale { get; } =
        int.TryParse(Environment.GetEnvironmentVariable("MELANGE_TEST_TIME_SCALE"), out var scale) && scale > 0 ? scale : 1;

    /// <summary>Applied to every node's storage before it is used.</summary>
    public Action<AzureBlobTuning>? Tune { get; set; }

    public int FailureTimeoutMs { get; set; } = 5_000;

    public int MinAppendIntervalMs { get; set; }

    public string Prefix { get; set; } = "";

    public BlobContainerClient Container => new BlobServiceClient(_azurite.ConnectionString).GetBlobContainerClient(_container);

    public Node Node(string name)
    {
        var root = Path.Combine(Root, name);
        var options = new ClusterOptions
        {
            ShardStorage = ShardStorageKind.AzureBlob,
            FailureTimeoutMs = FailureTimeoutMs * TimeScale,
            AzureBlob =
            {
                ConnectionString = _azurite.ConnectionString,
                Container = _container,
                Prefix = Prefix,
                MinAppendIntervalMs = MinAppendIntervalMs,
            },
        };
        var faults = new FaultPolicy();
        var storage = new AzureBlobShardStorage(options, configureClient: client => client.AddPolicy(faults, Azure.Core.HttpPipelinePosition.PerRetry));
        Tune?.Invoke(storage.Tuning);
        var node = new Node(storage, root, Path.Combine(root, "shards"), faults);
        _nodes.Add(node);
        return node;
    }

    public void Dispose()
    {
        // No storage request any node made, in any test, created or replaced a blob unconditionally.
        var unconditional = _nodes.SelectMany(static n => n.Faults!.Unconditional).ToList();
        foreach (var node in _nodes)
            node.Dispose();
        try
        {
            System.IO.Directory.Delete(Root, recursive: true);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
        }

        Assert.Empty(unconditional);
    }
}
