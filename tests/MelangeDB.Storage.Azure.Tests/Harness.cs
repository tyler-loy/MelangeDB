using Azure.Core;
using Azure.Storage.Blobs;
using MelangeDB.Core;
using Xunit;

namespace MelangeDB.Storage.Azure.Tests;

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
    private readonly List<Replica> _replicas = [];

    public Node(IShardStorage storage, string root, string shardDataPath, FaultPolicy? faults = null, FaultyShare? shareFaults = null)
    {
        Storage = storage;
        _root = root;
        ShardDataPath = shardDataPath;
        Faults = faults;
        ShareFaults = shareFaults;
    }

    public IShardStorage Storage { get; }

    public AzureBlobShardStorage Azure => (AzureBlobShardStorage)Storage;

    public AzureFilesShardStorage Files => (AzureFilesShardStorage)Storage;

    public FaultPolicy? Faults { get; }

    /// <summary>The faults and checks under an Azure Files node.</summary>
    public FaultyShare? ShareFaults { get; }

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
    public Owner Open(
        ulong shard, long term, Action<string>? beforeEngine = null, IShardMirror? mirror = null, Func<WarmStart?>? warmStart = null)
    {
        var options = CreateOptions();
        var store = Storage.Open(new ShardStoreRequest { Shard = shard, Term = term, Options = options, Mirror = mirror });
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
            warmStartSource: warmStart,
            store);
        var owner = new Owner(engine, store);
        _owners.Add(owner);
        return owner;
    }

    /// <summary>A replica of a shard on this node: the copy the storage keeps up, and the follower reading it.</summary>
    public Replica Follow(ulong shard)
    {
        var mirror = Storage.Follow(shard, ShardDataPath)!;
        var options = CreateOptions();
        options.CommitLog.Path = Path.Combine(mirror.Directory, "log");
        var replica = new Replica(mirror, new LogFollower(options, Model(), originator: 0));
        _replicas.Add(replica);
        return replica;
    }

    internal static SchemaRegistry Model() => new(new MelangeDB.Generated.MelangeModel().Tables());

    public void Dispose()
    {
        if (Faults is not null)
            Faults.Decide = null;
        if (ShareFaults is not null)
            ShareFaults.Decide = null;
        foreach (var owner in _owners)
            owner.Dispose();
        foreach (var replica in _replicas)
            replica.Dispose();
    }
}

/// <summary>A copy of a shard and the follower that reads it, as a shard node keeps them.</summary>
internal sealed class Replica(IShardMirror mirror, LogFollower follower) : IDisposable
{
    public IShardMirror Mirror { get; } = mirror;

    public LogFollower Follower { get; } = follower;

    public AzureBlobShardMirror Azure => (AzureBlobShardMirror)Mirror;

    public AzureFilesShardMirror Files => (AzureFilesShardMirror)Mirror;

    /// <summary>One round of a node's follower loop: fetch, then apply up to what the hub says is stored.</summary>
    public void Catch(ulong ceiling)
    {
        if (!Mirror.Refresh())
            return;
        Follower.Ceiling = ceiling;
        while (Follower.Poll() > 0)
        {
        }
    }

    public List<string> Names()
    {
        var schema = Node.Model().Get(typeof(Item));
        return [.. Follower.Store!.Scan(schema.Id)
            .Select(pair => ((Item)RowSerializer.Deserialize(schema, pair.Value.Span.ToArray())).Name)
            .Order(StringComparer.Ordinal)];
    }

    public void Dispose()
    {
        Follower.Dispose();
        Mirror.Dispose();
    }
}

/// <summary>One open shard: its engine and the store under it.</summary>
internal sealed class Owner(MelangeEngine engine, IShardStore store) : IDisposable
{
    private static readonly Identity Caller = Identity.Hash("storage-tests");

    public MelangeEngine Engine { get; } = engine;

    public IShardStore Store { get; } = store;

    public AzureBlobShardStore Azure => (AzureBlobShardStore)Store;

    public AzureFilesShardStore Files => (AzureFilesShardStore)Store;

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

    public BlobContainerClient Container => TestAccount.Client(_azurite.ConnectionString).GetBlobContainerClient(_container);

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
                ServiceUri = TestAccount.Endpoint ?? "",
                Container = _container,
                Prefix = Prefix,
                MinAppendIntervalMs = MinAppendIntervalMs,
            },
        };
        var faults = new FaultPolicy();
        var storage = new AzureBlobShardStorage(options, configureClient: client => client.AddPolicy(faults, global::Azure.Core.HttpPipelinePosition.PerRetry));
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
