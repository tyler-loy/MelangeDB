using Testcontainers.Azurite;
using Xunit;

namespace MelangeDB.Storage.AzureBlob.Tests;

[CollectionDefinition(Name)]
public sealed class AzuriteCollection : ICollectionFixture<AzuriteFixture>
{
    public const string Name = "azurite";
}

/// <summary>
/// One Azurite container for the collection; tests isolate by a blob container of their own
/// (<see cref="NewContainer"/>). When Docker is unavailable every test that needs it self-skips with
/// the reason, as the Postgres suite does.
/// </summary>
public sealed class AzuriteFixture : IAsyncLifetime
{
    /// <summary>The version the phase 39 plan's emulator table was checked against.</summary>
    public const string Image = "mcr.microsoft.com/azure-storage/azurite:3.38.0";

    private AzuriteContainer? _container;

    /// <summary>Why the container could not start, or null when Azurite is up.</summary>
    public string? UnavailableReason { get; private set; }

    public string ConnectionString => TestAccount.Endpoint is null ? _container!.GetConnectionString() : "";

    public async ValueTask InitializeAsync()
    {
        if (TestAccount.Endpoint is not null)
            return;

        try
        {
            _container = new AzuriteBuilder(Image).Build();
            await _container.StartAsync();
        }
        catch (Exception exception)
        {
            UnavailableReason = exception.Message;
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_container is not null)
            await _container.DisposeAsync();
    }

    /// <summary>Call first in every test that needs Azurite; skips the test when it is unavailable.</summary>
    public void SkipUnlessAvailable() =>
        Assert.SkipWhen(UnavailableReason is not null, $"Docker/Azurite unavailable: {UnavailableReason}");

    public static string NewContainer() => "m" + Guid.NewGuid().ToString("N")[..16];
}
