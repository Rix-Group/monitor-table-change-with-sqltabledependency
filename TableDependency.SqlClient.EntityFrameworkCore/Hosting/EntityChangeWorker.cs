using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.ChangeTracking;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System.Dynamic;
using TableDependency.SqlClient.Base.Enums;
using TableDependency.SqlClient.Base.EventArgs;
using TableDependency.SqlClient.EntityFrameworkCore.Changes;
using TableDependency.SqlClient.EntityFrameworkCore.Extensions;
using TableDependency.SqlClient.EntityFrameworkCore.Mapping;
using TableDependency.SqlClient.EntityFrameworkCore.Where;
using TableDependency.SqlClient.Hosting;

namespace TableDependency.SqlClient.EntityFrameworkCore.Hosting;

/// <summary>
/// Keeps <typeparamref name="TEntity"/>'s listener running and hands each change to every <see cref="IEntityChangeHandler{TEntity}"/>, in a DI scope of its own.
/// With tracking the changed row is attached to that scope's DbContext as <see cref="EntityState.Unchanged"/>: it is the database's state now, so attaching an insert as Added, or an update with its old values as originals, would make the handler's save write it again.
/// </summary>
internal sealed class EntityChangeWorker<TContext, TEntity>(
    ILogger<EntityChangeWorker<TContext, TEntity>> logger,
    IHostApplicationLifetime lifetime,
    IServiceProvider serviceProvider,
    EntityListenerTarget<TContext, TEntity> target,
    EntityChangeListenerOptions options,
    EntityChangeListenerHealth<TEntity> health)
    : SqlTableDependencyWorker<ExpandoObject>(logger, lifetime, serviceProvider, new EntityListenerProbe<TContext, TEntity>(target), new EntityTableDependencyBuilder<TContext, TEntity>(target, options), health)
    where TContext : DbContext where TEntity : class
{
    private readonly EntityListenerTarget<TContext, TEntity> _target = target;
    private readonly EntityChangeListenerOptions _options = options;

    protected override string WorkerName => $"{typeof(TEntity).Name} change listener";

    /// <summary>Reads the model before starting, so an entity v1 can't listen to stops the host's start rather than failing in the background.</summary>
    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        if (_options.RetryDelay is { } retryDelay)
            Delay = retryDelay;

        await _target.ResolveAsync(cancellationToken);

        using (var scope = ServiceProvider.CreateScope())
        {
            if (!scope.ServiceProvider.GetServices<IEntityChangeHandler<TEntity>>().Any())
                throw new InvalidOperationException($"No IEntityChangeHandler<{typeof(TEntity).Name}> is registered for its change listener.");
        }

        await base.StartAsync(cancellationToken);
    }

    protected override async Task HandleChangeAsync(RecordChangedEventArgs<ExpandoObject> e, CancellationToken ct)
    {
        var row = (ExpandoRecordChangedEventArgs)e;
        var map = _target.Map;
        var (entity, values) = map.Materialize(row.Columns, row.ValueEncoding, row.CultureInfo);
        var (original, originalValues) = row.OldColumns is { } oldRow ? map.Materialize(oldRow, row.ValueEncoding, row.CultureInfo) : default;
        var kind = e.ChangeType switch
        {
            ChangeType.Insert => EntityChangeKind.Added,
            ChangeType.Update => EntityChangeKind.Modified,
            ChangeType.Delete => EntityChangeKind.Deleted,
            _ => throw new InvalidOperationException($"A change notification carried no usable change type ({e.ChangeType}).")
        };

        await using var scope = ServiceProvider.CreateAsyncScope();
        DbContext? context = null;
        var ownsContext = false;

        try
        {
            if (_options.Tracking)
                (context, ownsContext) = await OpenContextAsync(scope.ServiceProvider, map, ct);

            var change = new EntityChange<TEntity>
            {
                Kind = kind,
                Entity = entity,
                Original = original,
                OriginalValues = originalValues,
                ModifiedProperties = originalValues is null ? null : map.Modified(originalValues, values),
                Values = values,
                Entry = context is null || kind is EntityChangeKind.Deleted ? null : Attach(context, entity, values, map),
                Context = context,
                ChangeId = e.ChangeId
            };

            foreach (var handler in scope.ServiceProvider.GetServices<IEntityChangeHandler<TEntity>>())
                await handler.HandleAsync(change, ct);
        }
        finally
        {
            if (ownsContext && context is not null)
                await context.DisposeAsync();
        }
    }

    /// <summary>
    /// The change's DbContext; when own changes are ignored, its connection is opened and marked so the trigger's filter skips what this context saves.
    /// The connection stays open until the context is disposed, and pooling clears the mark when it goes back to the pool.
    /// </summary>
    private async Task<(DbContext Context, bool Owned)> OpenContextAsync(IServiceProvider scope, EntityTableMap<TEntity> map, CancellationToken ct)
    {
        var (context, owned) = await EntityContexts.CreateAsync<TContext>(scope, ct);

        if (_options.IgnoreOwnChanges)
        {
            await context.Database.OpenConnectionAsync(ct);
            var key = map.ListenerKey;
            await context.Database.ExecuteSqlAsync($"EXEC sys.sp_set_session_context @key = {OwnChangesFilter.SessionKey}, @value = {key}", ct);
        }

        return (context, owned);
    }

    /// <summary>Tracks the row as it is in the database: Unchanged, shadow properties set as both current and original values.</summary>
    private static EntityEntry<TEntity> Attach(DbContext context, TEntity entity, IReadOnlyDictionary<string, object?> values, EntityTableMap<TEntity> map)
    {
        var entry = context.Entry(entity);
        entry.State = EntityState.Unchanged;

        foreach (var shadow in map.Columns.Select(c => c.Property).Where(p => p.IsShadowProperty()))
        {
            var property = entry.Property(shadow.Name);
            var value = values.GetValueOrDefault(shadow.Name);
            property.CurrentValue = value;
            property.OriginalValue = value;
            property.IsModified = false;
        }

        return entry;
    }
}