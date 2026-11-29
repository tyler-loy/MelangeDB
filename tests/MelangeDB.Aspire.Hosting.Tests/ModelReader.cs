using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;

namespace MelangeDB.Aspire.Hosting.Tests;

/// <summary>A project path for model tests; nothing runs it.</summary>
public sealed class FakeNode : IProjectMetadata
{
    public string ProjectPath => Path.Combine(AppContext.BaseDirectory, "FakeNode", "FakeNode.csproj");
}

internal static class ModelReader
{
    /// <summary>
    /// A builder for a model of the test's own making. Aspire's testing builder starts from an
    /// AppHost's entry point, which these tests do not have; a model is all they read, so a plain
    /// builder serves.
    /// </summary>
    public static IDistributedApplicationBuilder Builder(params string[] args) =>
        DistributedApplication.CreateBuilder(new DistributedApplicationOptions
        {
            Args = args,
            AssemblyName = typeof(Projects.MelangeDB_Sample_AppHost).Assembly.GetName().Name,
            DisableDashboard = true,
        });

    /// <summary>
    /// Runs a resource's environment callbacks in order, as the orchestrator would, and returns
    /// the <c>MelangeDb__*</c> values unresolved: strings, parameters, endpoint references and
    /// reference expressions. Later callbacks overwrite earlier ones, as they do at startup.
    /// </summary>
    public static async Task<Dictionary<string, object>> EnvironmentOf(
        IResource resource, DistributedApplicationOperation operation = DistributedApplicationOperation.Run)
    {
        var values = new Dictionary<string, object>();
        var context = new EnvironmentCallbackContext(new DistributedApplicationExecutionContext(operation), resource, values);
        foreach (var callback in resource.Annotations.OfType<EnvironmentCallbackAnnotation>())
            await callback.Callback(context);
        return values
            .Where(static pair => pair.Key.StartsWith("MelangeDb__", StringComparison.Ordinal))
            .ToDictionary(static pair => pair.Key, static pair => pair.Value);
    }
}
