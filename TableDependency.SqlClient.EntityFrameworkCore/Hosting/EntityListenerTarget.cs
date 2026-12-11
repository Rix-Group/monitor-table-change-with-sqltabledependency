using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using TableDependency.SqlClient.EntityFrameworkCore.Mapping;

namespace TableDependency.SqlClient.EntityFrameworkCore.Hosting;

/// <summary>
/// What one listener needs from its DbContext, read once when the worker starts: the entity's table map and the connection string.
/// The probe and builder read it lazily, since they are created before the worker starts.
/// </summary>
internal sealed class EntityListenerTarget<TContext, TEntity>(IServiceProvider serviceProvider) where TContext : DbContext where TEntity : class
{
    private (EntityTableMap<TEntity> Map, string ConnectionString)? _resolved;

    public EntityTableMap<TEntity> Map => Resolved.Map;
    public string ConnectionString => Resolved.ConnectionString;

    private (EntityTableMap<TEntity> Map, string ConnectionString) Resolved => _resolved
        ?? throw new InvalidOperationException("The listener target is read when the worker starts.");

    /// <summary>Reads the model and connection string from a throwaway DbContext; throws when the entity can't be listened to.</summary>
    public async Task ResolveAsync(CancellationToken ct)
    {
        await using var scope = serviceProvider.CreateAsyncScope();
        var (context, owned) = await EntityContexts.CreateAsync<TContext>(scope.ServiceProvider, ct);

        try
        {
            var connectionString = context.Database.GetConnectionString()
                ?? throw new InvalidOperationException($"{typeof(TContext).Name} has no connection string to listen with.");
            _resolved = (EntityTableMap<TEntity>.From(context.Model), connectionString);
        }
        finally
        {
            if (owned)
                await context.DisposeAsync();
        }
    }
}