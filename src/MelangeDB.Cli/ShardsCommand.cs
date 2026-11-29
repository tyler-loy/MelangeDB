using MelangeDB.Core;
using MelangeDB.Storage.AzureBlob;

namespace MelangeDB.Cli;

/// <summary>
/// <c>melange shards push|pull</c> (road-to-0.6 phase 39, beta): moves a cluster's shards between a
/// directory laid out as <c>Cluster:ShardDataPath</c> and Azure Blob shard storage. The transfer itself
/// is the driver's (<see cref="AzureBlobShardStorage.Push"/>, <see cref="AzureBlobShardStorage.Pull"/>);
/// this reads the arguments and keeps credentials off the command line.
/// </summary>
internal static class ShardsCommand
{
    private const string FromEnvironment = "env:";

    /// <summary>
    /// How long one request is retried before the command gives up. A node uses
    /// <c>Cluster:FailureTimeoutMs</c>; a tool that nothing waits on can wait longer.
    /// </summary>
    private const int RequestDeadlineMs = 30_000;

    public static int Run(string[] args, TextWriter output, TextWriter error)
    {
        if (args.Length == 0 || args[0] is not ("push" or "pull"))
            return Usage(error);
        var verb = args[0];
        string? directory = null;
        string? account = null;
        var container = new AzureBlobShardStorageOptions().Container;
        var prefix = "";
        for (var i = 1; i < args.Length; i++)
        {
            switch (args[i])
            {
                case "--azure-blob" when i + 1 < args.Length:
                    account = args[++i];
                    break;
                case "--container" when i + 1 < args.Length:
                    container = args[++i];
                    break;
                case "--prefix" when i + 1 < args.Length:
                    prefix = args[++i];
                    break;
                case "-o" or "--output" when verb == "pull" && i + 1 < args.Length && directory is null:
                    directory = args[++i];
                    break;
                case var value when verb == "push" && directory is null && !value.StartsWith('-'):
                    directory = value;
                    break;
                default:
                    return Usage(error);
            }
        }

        if (directory is null || account is null)
            return Usage(error);

        var cluster = new ClusterOptions
        {
            ShardStorage = ShardStorageKind.AzureBlob,
            FailureTimeoutMs = RequestDeadlineMs,
            AzureBlob = { Container = container, Prefix = prefix },
        };
        if (!TrySetAccount(cluster.AzureBlob, account, out var refusal))
        {
            error.WriteLine($"melange shards {verb}: {refusal}");
            return 2;
        }

        var where = prefix.Length == 0 ? $"container '{container}'" : $"container '{container}', prefix '{prefix}'";
        try
        {
            var storage = new AzureBlobShardStorage(cluster);
            return verb == "push" ? Push(storage, directory, where, output) : Pull(storage, directory, where, output);
        }
        catch (Exception exception) when (IsHandled(exception))
        {
            error.WriteLine($"melange shards {verb}: {exception.Message}");
            return 1;
        }
    }

    private static int Push(AzureBlobShardStorage storage, string directory, string where, TextWriter output)
    {
        var summary = storage.Push(directory, line => output.WriteLine($"  {line}"));
        foreach (var skipped in summary.Skipped)
            output.WriteLine($"  Left out '{skipped}': it holds no log.");
        output.WriteLine($"Pushed {summary.Shards.Count} shard(s) from {Path.GetFullPath(directory)} into {where}. Storage identity: {summary.Identity}.");
        output.WriteLine(
            "Next: set Cluster:ShardStorage = AzureBlob with these Cluster:AzureBlob settings on the hub and every shard node, " +
            "register UseAzureBlobShardStorage(), point each node's Cluster:ShardDataPath at an empty directory of its own " +
            "(not this one), and start the cluster. Keep this directory until the cluster serves every shard.");
        return 0;
    }

    private static int Pull(AzureBlobShardStorage storage, string directory, string where, TextWriter output)
    {
        var summary = storage.Pull(directory, line => output.WriteLine($"  {line}"));
        output.WriteLine($"Pulled {summary.Shards.Count} shard(s) from {where} into {Path.GetFullPath(directory)}.");
        output.WriteLine(
            "Each shard is as the storage held it when it was read. A filesystem cluster boots from it with " +
            "Cluster:ShardStorage = FileSystem and Cluster:ShardDataPath pointing here.");
        return 0;
    }

    /// <summary>
    /// <c>env:NAME</c> reads a connection string from that environment variable; an <c>https://</c>
    /// endpoint signs in with <c>DefaultAzureCredential</c>. Nothing secret is taken from the command
    /// line, where shell history and process listings keep it.
    /// </summary>
    internal static bool TrySetAccount(AzureBlobShardStorageOptions options, string account, out string refusal)
    {
        refusal = "";
        if (account.StartsWith(FromEnvironment, StringComparison.Ordinal))
        {
            var variable = account[FromEnvironment.Length..];
            if (Environment.GetEnvironmentVariable(variable) is not { Length: > 0 } connection)
            {
                refusal = $"--azure-blob {account}: the environment variable '{variable}' is not set.";
                return false;
            }

            options.ConnectionString = connection;
            return true;
        }

        if (Uri.TryCreate(account, UriKind.Absolute, out var uri) && uri.Scheme is "https" or "http" && account.IndexOf(';') < 0)
        {
            if (uri.Query.Length > 0)
            {
                refusal = "--azure-blob: the endpoint carries a query, which would be a SAS token on the command line. Give the bare " +
                    "endpoint, signed in with DefaultAzureCredential, or env:NAME naming a variable that holds a connection string.";
                return false;
            }

            options.ServiceUri = account;
            return true;
        }

        refusal = account.Contains('=', StringComparison.Ordinal)
            ? "--azure-blob: that looks like a connection string, which never goes on the command line. Put it in an environment " +
              "variable and pass env:NAME."
            : "--azure-blob takes an account's blob endpoint (https://<account>.blob.core.windows.net, signed in with " +
              "DefaultAzureCredential) or env:NAME, an environment variable holding a connection string.";
        return false;
    }

    private static bool IsHandled(Exception exception) =>
        exception is InvalidOperationException or InvalidDataException or IOException or UnauthorizedAccessException
            or ArgumentException or Azure.RequestFailedException or Azure.Identity.AuthenticationFailedException;

    private static int Usage(TextWriter error)
    {
        PrintUsage(error);
        return 2;
    }

    public static void PrintUsage(TextWriter error)
    {
        error.WriteLine("usage: melange shards push <shard-data-path> --azure-blob <endpoint | env:NAME> [--container <name>] [--prefix <prefix>]");
        error.WriteLine("       melange shards pull --azure-blob <endpoint | env:NAME> [--container <name>] [--prefix <prefix>] -o <shard-data-path>");
        error.WriteLine("  Moves a cluster's shards between a directory laid out as Cluster:ShardDataPath and Azure Blob shard storage (beta).");
        error.WriteLine("  push writes into storage that holds no shard; stop the cluster first. pull writes into a new or empty directory.");
        error.WriteLine("  <endpoint> is https://<account>.blob.core.windows.net, signed in with DefaultAzureCredential; env:NAME reads a");
        error.WriteLine($"  connection string from that environment variable. --container defaults to '{new AzureBlobShardStorageOptions().Container}', as Cluster:AzureBlob:Container does.");
    }
}
