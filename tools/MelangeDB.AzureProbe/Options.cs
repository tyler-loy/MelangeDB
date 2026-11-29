using System.Globalization;

namespace MelangeDB.AzureProbe;

internal sealed record AccountSpec(string Label, string Target, decimal PricePer10kWrites);

internal sealed record Options(
    string Command,
    IReadOnlyList<AccountSpec> Accounts,
    TimeSpan CellDuration,
    TimeSpan SoakDuration,
    int SoakShards,
    int SoakRate,
    TimeSpan? Interval,
    long MaxWrites,
    string OutputDirectory)
{
    public const string Usage = """
        melange-azure-probe <all|behaviour|latency|soak> --account <label>=<target> [--account ...]

          <target>   https://<account>.blob.core.windows.net   signs in with DefaultAzureCredential
                                                               (on a VM: its managed identity)
                     env:<NAME>                                a connection string read from that
                                                               environment variable, never typed here

          --minutes <n>        length of each latency cell (default 5)
          --soak-minutes <n>   length of the soak (default 60)
          --shards <n>         writers in the soak (default 16)
          --rate <n>           appends per second per soak writer (default 20)
          --interval-ms <n>    every writer, in every cell and the soak, appends once per <n> ms, as
                               CommitLog:FsyncPolicy = Interval would; adds 1 MiB cells, for the
                               bigger batches that builds up. Overrides --rate.
          --max-writes <n>     stop an account's measurements after this many writes (default 5000000)
          --price <label>=<n>  US dollars per 10,000 writes, for the cost lines
                               (default 0.0175 for a label containing "premium", else 0.05)
          --out <dir>          where results go (default ./probe-results)

        Everything is created in a container of the probe's own and deleted again.
        """;

    public static Options Parse(string[] args)
    {
        if (args.Length == 0 || args[0] is "-h" or "--help")
            throw new ArgumentException(Usage);
        var command = args[0] is "behavior" ? "behaviour" : args[0];
        if (command is not ("all" or "behaviour" or "latency" or "soak"))
            throw new ArgumentException($"Unknown command '{args[0]}'.\n\n{Usage}");

        var accounts = new List<(string Label, string Target)>();
        var prices = new Dictionary<string, decimal>(StringComparer.OrdinalIgnoreCase);
        var cell = 5.0;
        var soak = 60.0;
        var shards = 16;
        var rate = 20;
        TimeSpan? interval = null;
        var maxWrites = 5_000_000L;
        var output = "probe-results";

        for (var i = 1; i < args.Length; i += 2)
        {
            var flag = args[i];
            if (i + 1 >= args.Length)
                throw new ArgumentException($"{flag} needs a value.");
            var value = args[i + 1];
            switch (flag)
            {
                case "--account":
                    accounts.Add(Pair(flag, value));
                    break;
                case "--price":
                    var (label, price) = Pair(flag, value);
                    prices[label] = decimal.Parse(price, CultureInfo.InvariantCulture);
                    break;
                case "--minutes":
                    cell = Positive(flag, value);
                    break;
                case "--soak-minutes":
                    soak = Positive(flag, value);
                    break;
                case "--shards":
                    shards = Whole(flag, value);
                    break;
                case "--rate":
                    rate = Whole(flag, value);
                    break;
                case "--interval-ms":
                    interval = TimeSpan.FromMilliseconds(Whole(flag, value));
                    break;
                case "--max-writes":
                    maxWrites = Whole(flag, value);
                    break;
                case "--out":
                    output = value;
                    break;
                default:
                    throw new ArgumentException($"Unknown flag {flag}.\n\n{Usage}");
            }
        }

        if (accounts.Count == 0)
            throw new ArgumentException($"At least one --account is required.\n\n{Usage}");
        if (accounts.Select(static a => a.Label).Distinct(StringComparer.OrdinalIgnoreCase).Count() != accounts.Count)
            throw new ArgumentException("Each --account needs its own label.");

        var specs = accounts.Select(a => new AccountSpec(
            a.Label,
            a.Target,
            prices.TryGetValue(a.Label, out var p)
                ? p
                : a.Label.Contains("premium", StringComparison.OrdinalIgnoreCase) ? 0.0175m : 0.05m)).ToList();
        return new Options(command, specs, TimeSpan.FromMinutes(cell), TimeSpan.FromMinutes(soak), shards, rate, interval, maxWrites, output);
    }

    private static (string, string) Pair(string flag, string value)
    {
        var split = value.IndexOf('=', StringComparison.Ordinal);
        return split > 0 && split < value.Length - 1
            ? (value[..split], value[(split + 1)..])
            : throw new ArgumentException($"{flag} takes <label>=<value>.");
    }

    private static double Positive(string flag, string value) =>
        double.TryParse(value, CultureInfo.InvariantCulture, out var number) && number > 0
            ? number
            : throw new ArgumentException($"{flag} takes a positive number, not '{value}'.");

    private static int Whole(string flag, string value) =>
        int.TryParse(value, CultureInfo.InvariantCulture, out var number) && number > 0
            ? number
            : throw new ArgumentException($"{flag} takes a whole number above zero, not '{value}'.");
}
