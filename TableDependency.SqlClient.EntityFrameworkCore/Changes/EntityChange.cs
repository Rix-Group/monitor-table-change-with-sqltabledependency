using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.ChangeTracking;
using Microsoft.EntityFrameworkCore.Metadata;

namespace TableDependency.SqlClient.EntityFrameworkCore.Changes;

/// <summary>
/// One row's change, as an entity.
/// What happened is <see cref="Kind"/>, <see cref="Original"/> and <see cref="ModifiedProperties"/>.
/// <see cref="Entry"/>, when tracking, is the row as it now is in the database: <see cref="EntityState.Unchanged"/>, so saving writes only what the handler changes.
/// </summary>
public sealed class EntityChange<TEntity> where TEntity : class
{
    public required EntityChangeKind Kind { get; init; }

    /// <summary>The row after the change; for <see cref="EntityChangeKind.Deleted"/>, the row as it was.</summary>
    public required TEntity Entity { get; init; }

    /// <summary>The row before an update, detached; null for inserts and deletes, and for an update whose old row SQL Server could not identify (several rows updated with a key column assigned).</summary>
    public TEntity? Original { get; init; }

    /// <summary>The properties whose value changed, compared with each property's value comparer; null whenever <see cref="Original"/> is.</summary>
    public IReadOnlyList<IProperty>? ModifiedProperties { get; init; }

    /// <summary>Every mapped property's value after the change, shadow properties included, by property name.</summary>
    public required IReadOnlyDictionary<string, object?> Values { get; init; }

    /// <summary>Every mapped property's value before an update, as <see cref="Values"/>; null whenever <see cref="Original"/> is.</summary>
    public IReadOnlyDictionary<string, object?>? OriginalValues { get; init; }

    /// <summary>The tracked entry for <see cref="Entity"/>; null without tracking, and for deletes, since the row is gone.</summary>
    public EntityEntry<TEntity>? Entry { get; init; }

    /// <summary>The change's own DbContext when tracking, disposed once every handler has run; null without tracking.</summary>
    public DbContext? Context { get; init; }

    /// <summary>The trigger's id for this row's change, the same on every redelivery of a persisted listener: deduplicate with it.</summary>
    public Guid? ChangeId { get; init; }
}