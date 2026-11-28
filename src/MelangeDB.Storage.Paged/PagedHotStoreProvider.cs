using MelangeDB.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace MelangeDB.Storage.Paged;

/// <summary>
/// The provider <c>UsePagedHotStore()</c> registers; <c>HotStore:Engine</c> Auto selects it by its
/// presence. The store runs on MelangeLog, the only engine since 0.6.
/// </summary>
public sealed class PagedHotStoreProvider : IHotStoreProvider
{
    private readonly IPagedKvFactory? _engine;

    /// <summary>The paged store on MelangeLog, configured from <c>HotStore:MelangeLog:*</c>.</summary>
    public PagedHotStoreProvider()
    {
    }

    /// <summary>The paged store over a given engine, whatever the options say: the tests' and the bake-off's override.</summary>
    internal PagedHotStoreProvider(IPagedKvFactory engine) => _engine = engine;

    public HotStoreEngine Engine => HotStoreEngine.Paged;

    public IHotStore Create(HotStoreContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        return new PagedHotStore(
            context,
            _engine ?? PagedEngines.Default(context.Options.HotStore, context.LoggerFactory));
    }
}

/// <summary>Registers the paged hot store on the MelangeDB builder.</summary>
public static class PagedMelangeDbBuilderExtensions
{
    /// <summary>
    /// Registers the paged hot store. With <c>HotStore:Engine</c> at its default of
    /// <c>Auto</c>, this registration <em>is</em> the selection — selection by registration, not
    /// by path. The in-memory store remains available by setting <c>HotStore:Engine</c> to
    /// <c>InMemory</c> without removing this call.
    /// </summary>
    public static MelangeDbBuilder UsePagedHotStore(this MelangeDbBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.TryAddSingleton<IHotStoreProvider, PagedHotStoreProvider>();
        return builder;
    }
}
