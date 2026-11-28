using MelangeDB.Core;
using MelangeDB.Storage.Paged;

// The namespace the paged store had before 0.6, kept for this one forwarder: a host written against
// 0.5 says `using MelangeDB.Storage.Faster;` and `UseFasterHotStore()`, and both have to resolve for
// the call to compile with a warning rather than fail on the using directive.
namespace MelangeDB.Storage.Faster;

/// <summary>The paged store's registration under its name before 0.6. Removed in 0.7.</summary>
public static class FasterMelangeDbBuilderExtensions
{
    /// <summary>
    /// Registers the paged hot store, exactly as <see cref="PagedMelangeDbBuilderExtensions.UsePagedHotStore"/>
    /// does. Named after the FASTER engine, which the paged store no longer contains since 0.6; it
    /// stays one release so upgrading is a warning, not a compile error.
    /// </summary>
    [Obsolete("UseFasterHotStore() is the paged store's registration under its name before 0.6. Call UsePagedHotStore() (namespace MelangeDB.Storage.Paged); this forwarder is removed in 0.7.")]
    public static MelangeDbBuilder UseFasterHotStore(this MelangeDbBuilder builder) => builder.UsePagedHotStore();
}
