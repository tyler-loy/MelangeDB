using MelangeDB.Core;
using Xunit;

namespace MelangeDB.LoadTest.Tests;

/// <summary>
/// The shard storage flags (<c>--azure-blob</c>, and <c>--azure-files</c> with its share and segment
/// size): what each parses to, what a node's settings become, what <c>all</c> passes to its serve
/// process, and what is refused. Azure Files has no emulator, so no run here reaches a share.
/// </summary>
public class ShardStorageOptionsTests
{
    [Fact]
    public void Azure_files_parses_with_its_share_segment_size_prefix_and_append_interval()
    {
        var options = Parse("failover", "--azure-files", "https://acct.file.core.windows.net", "--azure-share", "probe",
            "--azure-files-segment-bytes", "1048576", "--azure-min-append-ms", "0", "--azure-prefix", "run-1");

        Assert.Equal("https://acct.file.core.windows.net", options.AzureFiles);
        Assert.Null(options.AzureBlob);
        Assert.Equal("probe", options.AzureShare);
        Assert.Equal(1L << 20, options.AzureFilesSegmentBytes);
        Assert.Equal(0, options.AzureMinAppendMs);
        Assert.Equal("run-1", options.AzurePrefix);
        Assert.Equal("azure-files", options.ShardStorage);
        Assert.Equal("azure-blob", Parse("serve", "--azure-blob", "env:X").ShardStorage);
        Assert.Equal("filesystem", Parse("serve").ShardStorage);
    }

    [Fact]
    public void A_nodes_settings_name_the_share_its_directory_and_the_driver_settings_for_an_endpoint()
    {
        var options = Parse("serve", "--azure-files", "https://acct.file.core.windows.net", "--azure-share", "probe",
            "--azure-files-segment-bytes", "2097152", "--azure-min-append-ms", "0", "--azure-prefix", "run-1");
        var settings = new Dictionary<string, string?>();
        ShardStorageSettings.Apply(settings, options, "work-dir");

        Assert.Equal("AzureFiles", settings["MelangeDb:Cluster:ShardStorage"]);
        Assert.Equal("work-dir", settings["MelangeDb:Cluster:ShardDataPath"]);
        Assert.Equal("https://acct.file.core.windows.net", settings["MelangeDb:Cluster:AzureFiles:ServiceUri"]);
        Assert.Equal("", settings["MelangeDb:Cluster:AzureFiles:ConnectionString"]);
        Assert.Equal("probe", settings["MelangeDb:Cluster:AzureFiles:Share"]);
        Assert.Equal("run-1", settings["MelangeDb:Cluster:AzureFiles:Prefix"]);
        Assert.Equal("0", settings["MelangeDb:Cluster:AzureFiles:MinAppendIntervalMs"]);
        Assert.Equal("2097152", settings["MelangeDb:Cluster:AzureFiles:SegmentBytes"]);
        Assert.DoesNotContain(settings.Keys, static key => key.Contains("AzureBlob", StringComparison.Ordinal));
    }

    [Fact]
    public void Unset_flags_leave_the_library_defaults_and_env_reads_a_connection_string()
    {
        var variable = "MELANGE_TEST_LOADTEST_FILES_" + Guid.NewGuid().ToString("N")[..8].ToUpperInvariant();
        Environment.SetEnvironmentVariable(variable, "DefaultEndpointsProtocol=https;AccountName=a;AccountKey=Yg==");
        try
        {
            var cluster = new ClusterOptions();
            ShardStorageSettings.Apply(cluster, Parse("serve", "--azure-files", $"env:{variable}"));
            var defaults = new AzureFilesShardStorageOptions();
            Assert.Equal(ShardStorageKind.AzureFiles, cluster.ShardStorage);
            Assert.Equal("DefaultEndpointsProtocol=https;AccountName=a;AccountKey=Yg==", cluster.AzureFiles.ConnectionString);
            Assert.Equal("", cluster.AzureFiles.ServiceUri);
            Assert.Equal(defaults.Share, cluster.AzureFiles.Share);
            Assert.Equal(defaults.MinAppendIntervalMs, cluster.AzureFiles.MinAppendIntervalMs);
            Assert.Equal(defaults.SegmentBytes, cluster.AzureFiles.SegmentBytes);

            // The interval applies to whichever storage is named.
            var blob = new ClusterOptions();
            ShardStorageSettings.Apply(blob, Parse("serve", "--azure-blob", $"env:{variable}", "--azure-min-append-ms", "7"));
            Assert.Equal(ShardStorageKind.AzureBlob, blob.ShardStorage);
            Assert.Equal(7, blob.AzureBlob.MinAppendIntervalMs);
        }
        finally
        {
            Environment.SetEnvironmentVariable(variable, null);
        }
    }

    [Fact]
    public void Each_run_gets_a_place_of_its_own_and_one_named_is_kept()
    {
        var files = Parse("serve", "--azure-files", "env:X");
        Assert.True(ShardStorageSettings.NewPlaceUnlessNamed(files, "loadtest"));
        Assert.StartsWith("melange-loadtest-", files.AzurePrefix, StringComparison.Ordinal);
        Assert.Equal("", files.AzureContainer);
        var first = files.AzurePrefix;
        ShardStorageSettings.NewPlace(files, "failover");
        Assert.StartsWith("melange-failover-", files.AzurePrefix, StringComparison.Ordinal);
        Assert.NotEqual(first, files.AzurePrefix);

        var blob = Parse("serve", "--azure-blob", "env:X");
        Assert.True(ShardStorageSettings.NewPlaceUnlessNamed(blob, "loadtest"));
        Assert.StartsWith("melange-loadtest-", blob.AzureContainer, StringComparison.Ordinal);

        Assert.False(ShardStorageSettings.NewPlaceUnlessNamed(Parse("serve", "--azure-files", "env:X", "--azure-prefix", "mine"), "loadtest"));
        Assert.False(ShardStorageSettings.NewPlaceUnlessNamed(Parse("serve", "--azure-blob", "env:X", "--azure-container", "mine"), "loadtest"));
        Assert.False(ShardStorageSettings.NewPlaceUnlessNamed(Parse("serve"), "loadtest"));
    }

    [Fact]
    public void All_passes_the_storage_and_the_place_it_named_to_its_serve_process()
    {
        var options = Parse("all", "--azure-files", "env:MELANGE_FILES", "--azure-share", "probe",
            "--azure-files-segment-bytes", "1048576", "--azure-min-append-ms", "20");
        ShardStorageSettings.NewPlaceUnlessNamed(options, "loadtest");
        var arguments = LoadTestTool.ServeArguments(options);

        AssertFlag(arguments, "--azure-files", "env:MELANGE_FILES");
        AssertFlag(arguments, "--azure-prefix", options.AzurePrefix);
        AssertFlag(arguments, "--azure-share", "probe");
        AssertFlag(arguments, "--azure-files-segment-bytes", "1048576");
        AssertFlag(arguments, "--azure-min-append-ms", "20");
        Assert.DoesNotContain("--azure-blob", arguments);

        // And the serve process reads them back as the same storage, in the same place.
        var serve = LoadTestOptions.Parse([.. arguments], 1, TextWriter.Null)!;
        Assert.Equal(options.AzureFiles, serve.AzureFiles);
        Assert.Equal(options.AzurePrefix, serve.AzurePrefix);
        Assert.False(ShardStorageSettings.NewPlaceUnlessNamed(serve, "loadtest"));

        var blob = Parse("all", "--azure-blob", "env:MELANGE_BLOBS");
        ShardStorageSettings.NewPlaceUnlessNamed(blob, "loadtest");
        var blobArguments = LoadTestTool.ServeArguments(blob);
        AssertFlag(blobArguments, "--azure-blob", "env:MELANGE_BLOBS");
        AssertFlag(blobArguments, "--azure-container", blob.AzureContainer);
        Assert.DoesNotContain("--azure-files", blobArguments);
        Assert.DoesNotContain("--azure", string.Join(' ', LoadTestTool.ServeArguments(Parse("all"))), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("two shard storages", "--azure-blob", "env:X", "--azure-files", "env:Y")]
    [InlineData("apply only with --azure-files", "--azure-share", "s")]
    [InlineData("apply only with --azure-files", "--azure-blob", "env:X", "--azure-share", "s")]
    [InlineData("apply only with --azure-files", "--azure-files-segment-bytes", "1048576")]
    [InlineData("apply only with --azure-files", "--azure-prefix", "p")]
    [InlineData("applies only with --azure-blob", "--azure-files", "env:X", "--azure-container", "c")]
    [InlineData("with --azure-blob or --azure-files", "--azure-min-append-ms", "20")]
    [InlineData("takes 0 or more", "--azure-files", "env:X", "--azure-min-append-ms", "-1")]
    [InlineData("cannot be empty", "--azure-files", "env:X", "--azure-share", "")]
    [InlineData("1048576 (1 MiB) to 1073741824 (1 GiB)", "--azure-files", "env:X", "--azure-files-segment-bytes", "1048575")]
    [InlineData("1048576 (1 MiB) to 1073741824 (1 GiB)", "--azure-files", "env:X", "--azure-files-segment-bytes", "1073741825")]
    [InlineData("could not parse", "--azure-files", "env:X", "--azure-files-segment-bytes", "16MiB")]
    [InlineData("needs a value", "--azure-files")]
    public void Shard_storage_flags_that_do_not_fit_are_refused(string refusal, params string[] flags)
    {
        using var error = new StringWriter();
        Assert.Null(LoadTestOptions.Parse(["failover", .. flags], 1, error));
        Assert.Contains(refusal, error.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_run_whose_connection_string_variable_is_unset_says_so_and_exits()
    {
        using var console = new StringWriter();
        var variable = "MELANGE_TEST_NOT_SET_" + Guid.NewGuid().ToString("N");
        var exitCode = await LoadTestTool.RunAsync(
            ["all", "--smoke", "--in-process-server", "--azure-files", $"env:{variable}"],
            console,
            TestContext.Current.CancellationToken)
            .WaitAsync(TimeSpan.FromMinutes(2), TestContext.Current.CancellationToken);

        Assert.Equal(1, exitCode);
        Assert.Contains($"--azure-files env:{variable}: the environment variable {variable} is not set.", console.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public void Append_percentiles_are_read_from_the_buckets_of_the_window()
    {
        var bounds = StorageStat.BoundsMs;
        Assert.Equal(0.1, bounds[0], 6);
        Assert.True(bounds[^1] > 600_000);
        var at20 = Array.FindIndex(bounds, static b => b >= 20);
        var at5000 = Array.FindIndex(bounds, static b => b >= 5_000);

        // Before the window: 100 appends at 5 s. In it: 98 at about 20 ms and 2 at about 5 s.
        var start = Stat(new() { [at5000] = 100 }, 6_000);
        var end = Stat(new() { [at20] = 98, [at5000] = 102 }, 6_000);

        Assert.Equal(bounds[at20], end.AppendMs(start, 0.50));
        Assert.Equal(bounds[at20], end.AppendMs(start, 0.98));
        Assert.Equal(bounds[at5000], end.AppendMs(start, 0.99));
        Assert.Equal(0, start.AppendMs(start, 0.5));

        // The last bucket is anything longer than the last bound: its percentile is the longest append.
        var longest = Stat(new() { [bounds.Length] = 1 }, 900_000);
        Assert.Equal(900_000, longest.AppendMs(null, 0.5));
    }

    private static StorageStat Stat(Dictionary<int, long> counts, double maxMs)
    {
        var buckets = new long[StorageStat.BoundsMs.Length + 1];
        foreach (var (index, count) in counts)
            buckets[index] = count;
        return new StorageStat { Appends = counts.Values.Sum(), AppendBuckets = buckets, AppendMaxMs = maxMs };
    }

    private static void AssertFlag(List<string> arguments, string flag, string value)
    {
        var at = arguments.IndexOf(flag);
        Assert.True(at >= 0, $"{flag} is not passed: {string.Join(' ', arguments)}");
        Assert.Equal(value, arguments[at + 1]);
    }

    private static LoadTestOptions Parse(string command, params string[] flags)
    {
        using var error = new StringWriter();
        var options = LoadTestOptions.Parse([command, .. flags], 1, error);
        Assert.True(options is not null, error.ToString());
        return options;
    }
}
