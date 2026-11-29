using Azure.Identity;
using Azure.Storage.Blobs;

namespace MelangeDB.AzureProbe;

/// <summary>One storage account under test, and the throwaway container the probe works in.</summary>
internal sealed class Account
{
    private long _writes;

    private Account(AccountSpec spec, BlobContainerClient container, long maxWrites)
    {
        Spec = spec;
        Container = container;
        MaxWrites = maxWrites;
    }

    public AccountSpec Spec { get; }

    public BlobContainerClient Container { get; }

    public long MaxWrites { get; }

    /// <summary>Billable writes issued so far: appends, creates, seals and uploads, successful or not.</summary>
    public long Writes => Interlocked.Read(ref _writes);

    public bool BudgetSpent => Writes >= MaxWrites;

    public decimal Cost => Writes / 10_000m * Spec.PricePer10kWrites;

    public void CountWrite() => Interlocked.Increment(ref _writes);

    public static async Task<Account> OpenAsync(AccountSpec spec, long maxWrites, CancellationToken cancellationToken)
    {
        // No SDK retries: a retried call would hide both the latency and the failure being measured.
        var options = new BlobClientOptions();
        options.Retry.MaxRetries = 0;
        options.Retry.NetworkTimeout = TimeSpan.FromSeconds(30);

        BlobServiceClient service;
        if (spec.Target.StartsWith("env:", StringComparison.Ordinal))
        {
            var name = spec.Target["env:".Length..];
            var connection = Environment.GetEnvironmentVariable(name);
            if (string.IsNullOrEmpty(connection))
                throw new ArgumentException($"--account {spec.Label}: the environment variable {name} is not set.");
            service = new BlobServiceClient(connection, options);
        }
        else if (Uri.TryCreate(spec.Target, UriKind.Absolute, out var uri) && uri.Scheme == Uri.UriSchemeHttps)
        {
            service = new BlobServiceClient(uri, new DefaultAzureCredential(), options);
        }
        else
        {
            throw new ArgumentException($"--account {spec.Label}: the target is an https:// account URL or env:<NAME>.");
        }

        var container = service.GetBlobContainerClient($"melange-probe-{Guid.NewGuid():N}");
        await container.CreateAsync(cancellationToken: cancellationToken);
        return new Account(spec, container, maxWrites);
    }
}
