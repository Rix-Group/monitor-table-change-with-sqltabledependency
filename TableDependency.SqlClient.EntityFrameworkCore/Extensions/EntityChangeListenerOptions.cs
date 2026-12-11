using TableDependency.SqlClient.Base.Enums;
using TableDependency.SqlClient.Base.Interfaces;

namespace TableDependency.SqlClient.EntityFrameworkCore.Extensions;

/// <summary>How one entity's table is listened to.</summary>
public sealed class EntityChangeListenerOptions
{
    /// <summary>
    /// Attach each changed row to a DbContext of its own, as a tracking query would (on by default).
    /// The context is the change scope's <c>TContext</c> when one is registered (<c>AddDbContext</c>), so a handler injecting it gets the same instance; otherwise one from <c>IDbContextFactory&lt;TContext&gt;</c>.
    /// </summary>
    public bool Tracking { get; set; } = true;

    /// <summary>
    /// Skip changes written through a change's own DbContext, so a handler that saves the table it listens to doesn't hear its own save (on by default; tracking only).
    /// The context's connection is marked with <c>SESSION_CONTEXT</c>, which the trigger's filter reads; an execution strategy that reopens the connection loses the mark.
    /// </summary>
    public bool IgnoreOwnChanges { get; set; } = true;

    public NotifyOn NotifyOn { get; set; } = NotifyOn.All;

    /// <summary>Set to keep changes queued while no listener runs, delivered at least once; one queue per id, so only one listener with that id receives each change.</summary>
    public string? PersistentId { get; set; }

    /// <summary>A filter on the row, as SQL over the table's columns; combined with the own-changes filter.</summary>
    public ITableDependencyFilter? Filter { get; set; }

    /// <summary>The worker's first wait before restarting a failed listener, doubling to its cap; null keeps the worker's default.</summary>
    public TimeSpan? RetryDelay { get; set; }
}