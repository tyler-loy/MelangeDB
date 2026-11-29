using Azure.Identity;
using Azure.Storage.Blobs;

namespace MelangeDB.Storage.AzureBlob.Tests;

/// <summary>
/// A real storage account in place of Azurite, for a run by hand: set <c>MELANGE_TEST_AZURE_BLOB_URI</c>
/// to its blob endpoint, and <c>DefaultAzureCredential</c> signs in. The tests leave their containers
/// behind, so use an account kept for testing.
/// </summary>
internal static class TestAccount
{
    public static string? Endpoint { get; } =
        Environment.GetEnvironmentVariable("MELANGE_TEST_AZURE_BLOB_URI") is { Length: > 0 } uri ? uri : null;

    public static BlobServiceClient Client(string connectionString, BlobClientOptions? options = null) => Endpoint is null
        ? new BlobServiceClient(connectionString, options)
        : new BlobServiceClient(new Uri(Endpoint), new DefaultAzureCredential(), options);
}
