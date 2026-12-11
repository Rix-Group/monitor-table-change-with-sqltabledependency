namespace TableDependency.SqlClient.EntityFrameworkCore.Changes;

/// <summary>
/// Handles changes to <typeparamref name="TEntity"/>'s table. Resolved from a DI scope of its own per change, so scoped services, the tracked DbContext among them, belong to that change.
/// A handler that throws fails the change: a persisted listener delivers it again, so a handler that writes must be safe to run twice.
/// </summary>
public interface IEntityChangeHandler<TEntity> where TEntity : class
{
    public Task HandleAsync(EntityChange<TEntity> change, CancellationToken ct);
}