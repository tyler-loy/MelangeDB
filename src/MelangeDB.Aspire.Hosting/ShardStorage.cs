namespace Aspire.Hosting.ApplicationModel;

/// <summary>
/// A cluster's shard storage, as <c>WithAzureBlobShardStorage</c> or <c>WithAzureFilesShardStorage</c>
/// set it: the driver (<c>AzureBlob</c> or <c>AzureFiles</c>, which is also the configuration section),
/// the resource whose connection string names the account, and the container or share and prefix.
/// </summary>
internal sealed record ShardStorageSettings(
    string Kind,
    IResourceBuilder<IResourceWithConnectionString> Storage,
    string? Place,
    string? Prefix)
{
    public const string AzureBlob = "AzureBlob";
    public const string AzureFiles = "AzureFiles";

    /// <summary>The drivers' own default for <c>Container</c> and <c>Share</c>, written out so the dashboard shows it.</summary>
    public const string DefaultPlace = "melange-shards";

    /// <summary><c>Container</c> for blobs, <c>Share</c> for files.</summary>
    public string PlaceName => Kind == AzureBlob ? "Container" : "Share";

    public string Key(string setting) => $"MelangeDb__Cluster__{Kind}__{setting}";

    /// <summary>
    /// What the resolved connection string means for this driver's settings. Throws when it names
    /// a container that is not the one asked for, or a container at all for Azure Files.
    /// </summary>
    public ShardStorageAccount Interpret(string? connectionString)
    {
        if (string.IsNullOrWhiteSpace(connectionString))
        {
            throw new InvalidOperationException(
                $"The MelangeDB shard storage resource '{Storage.Resource.Name}' has no connection string.");
        }

        var account = ShardStorageAccount.Parse(connectionString);
        if (account.ContainerName is { } named)
        {
            if (Kind != AzureBlob)
            {
                throw new InvalidOperationException(
                    $"The connection string of '{Storage.Resource.Name}' names a blob container ('{named}'), but the cluster's " +
                    "shard storage is AzureFiles, which needs a file share. Pass the storage account's connection string.");
            }

            if (Place is not null && !string.Equals(Place, named, StringComparison.Ordinal))
            {
                throw new InvalidOperationException(
                    $"The connection string of '{Storage.Resource.Name}' names blob container '{named}', but " +
                    $"WithAzureBlobShardStorage was given container '{Place}'. Pass one or the other.");
            }
        }

        return account;
    }

    /// <summary>The container or share: the one asked for, else the one the connection string names, else the drivers' default.</summary>
    public string PlaceOf(ShardStorageAccount account) => Place ?? account.ContainerName ?? DefaultPlace;
}

/// <summary>
/// A connection string from an Aspire resource, read as MelangeDB's account settings. Aspire's
/// Azure Storage resources (13.6.5) produce three forms:
/// <list type="bullet">
/// <item>an emulator's (<c>RunAsEmulator</c>): an account-key connection string,
/// <c>DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=…;BlobEndpoint=…;</c>,
/// which is <c>ConnectionString</c>;</item>
/// <item>a provisioned account's blob service (<c>AddBlobs</c>): the endpoint alone,
/// <c>https://{account}.blob.core.windows.net/</c>, for a managed identity, which is <c>ServiceUri</c>;</item>
/// <item>a blob container (<c>AddBlobContainer</c>): either of those followed by
/// <c>;ContainerName={name}</c>, with the provisioned endpoint written <c>Endpoint={uri}</c>. The
/// container becomes <c>Container</c>, and the rest is read as above.</item>
/// </list>
/// A connection string from <c>AddConnectionString</c> is read by the same rules: a bare http(s) URI
/// is an endpoint, anything else a connection string.
/// </summary>
internal readonly record struct ShardStorageAccount(string? ServiceUri, string? ConnectionString, string? ContainerName)
{
    public static ShardStorageAccount Parse(string value)
    {
        var text = value.Trim();
        if (IsEndpoint(text))
            return new(text, null, null);

        var segments = text.Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        var pairs = new List<(string Key, string Value, string Raw)>(segments.Length);
        foreach (var segment in segments)
        {
            var equals = segment.IndexOf('=', StringComparison.Ordinal);
            if (equals <= 0)
                return new(null, text, null); // Not key=value pairs: the driver says what is wrong with it.
            pairs.Add((segment[..equals].Trim(), segment[(equals + 1)..].Trim(), segment));
        }

        string? container = null;
        var rest = new List<(string Key, string Value, string Raw)>(pairs.Count);
        foreach (var pair in pairs)
        {
            if (pair.Key.Equals("ContainerName", StringComparison.OrdinalIgnoreCase))
                container = pair.Value;
            else
                rest.Add(pair);
        }

        // Aspire's container on a provisioned account: Endpoint={uri};ContainerName={name}, no key.
        var endpoint = rest.Where(static p => p.Key.Equals("Endpoint", StringComparison.OrdinalIgnoreCase)).ToList();
        if (endpoint.Count == 1 && rest.Count == 1 && IsEndpoint(endpoint[0].Value))
            return new(endpoint[0].Value, null, container);

        return container is null
            ? new(null, text, null)
            : new(null, string.Join(';', rest.Select(static p => p.Raw)), container);
    }

    private static bool IsEndpoint(string text) =>
        Uri.TryCreate(text, UriKind.Absolute, out var uri) && (uri.Scheme == Uri.UriSchemeHttps || uri.Scheme == Uri.UriSchemeHttp);
}

/// <summary>
/// One of a node's account settings (<c>ServiceUri</c>, <c>ConnectionString</c>, <c>Container</c>),
/// worked out from the storage resource's connection string when the node starts. Which of
/// <c>ServiceUri</c> and <c>ConnectionString</c> a resource's string belongs in depends on its value
/// (an emulator's is a connection string, a provisioned account's an endpoint), which is known only
/// then; the other of the two is set empty, so a value in the node's own configuration cannot make
/// it two.
/// </summary>
internal sealed class ShardStorageValue(ShardStorageSettings settings, string setting) : IValueProvider, IValueWithReferences
{
    public ShardStorageSettings Settings => settings;

    /// <summary><c>ServiceUri</c>, <c>ConnectionString</c> or <c>Container</c>.</summary>
    public string Setting => setting;

    public IEnumerable<object> References => [settings.Storage.Resource];

    public async ValueTask<string?> GetValueAsync(CancellationToken cancellationToken = default) =>
        Select(await settings.Storage.Resource.ConnectionStringExpression.GetValueAsync(cancellationToken).ConfigureAwait(false));

    public async ValueTask<string?> GetValueAsync(ValueProviderContext context, CancellationToken cancellationToken = default) =>
        Select(await settings.Storage.Resource.ConnectionStringExpression.GetValueAsync(context, cancellationToken).ConfigureAwait(false));

    private string Select(string? connectionString)
    {
        var account = settings.Interpret(connectionString);
        return setting switch
        {
            "ServiceUri" => account.ServiceUri ?? "",
            "ConnectionString" => account.ConnectionString ?? "",
            "Container" => settings.PlaceOf(account),
            _ => throw new InvalidOperationException($"Unknown shard storage setting '{setting}'."),
        };
    }

    public override string ToString() => $"{settings.Key(setting)} from {settings.Storage.Resource.Name}";
}
