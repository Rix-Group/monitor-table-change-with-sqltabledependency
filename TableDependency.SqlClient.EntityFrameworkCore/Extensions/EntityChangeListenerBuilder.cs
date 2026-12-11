using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using TableDependency.SqlClient.EntityFrameworkCore.Changes;
using TableDependency.SqlClient.EntityFrameworkCore.Hosting;

namespace TableDependency.SqlClient.EntityFrameworkCore.Extensions;

/// <summary>Chooses which of <typeparamref name="TContext"/>'s entities are listened to; see <see cref="EntityChangeListenerServiceCollectionExtensions"/>.</summary>
public sealed class EntityChangeListenerBuilder<TContext>(IServiceCollection services) where TContext : DbContext
{
    /// <summary>
    /// Listens to <typeparamref name="TEntity"/>'s table and hands each change to <typeparamref name="THandler"/>, registered scoped.
    /// Further handlers for the entity can be registered as <see cref="IEntityChangeHandler{TEntity}"/>; each change runs them in order, sharing its DbContext.
    /// </summary>
    public EntityChangeListenerBuilder<TContext> Listen<TEntity, THandler>(Action<EntityChangeListenerOptions>? configure = null)
        where TEntity : class
        where THandler : class, IEntityChangeHandler<TEntity>
    {
        // A second Listen for the entity would start a second worker, and each would run every handler: each change handled twice.
        if (services.Any(d => d.ServiceType == typeof(EntityChangeListenerHealth<TEntity>)))
            throw new InvalidOperationException($"{typeof(TEntity).Name} is already listened to. Register further handlers as IEntityChangeHandler<{typeof(TEntity).Name}>; they run on the one listener.");

        var options = new EntityChangeListenerOptions();
        configure?.Invoke(options);

        services.AddScoped<IEntityChangeHandler<TEntity>, THandler>();
        services.AddSingleton<EntityChangeListenerHealth<TEntity>>();
        services.AddHostedService(sp => ActivatorUtilities.CreateInstance<EntityChangeWorker<TContext, TEntity>>(sp, new EntityListenerTarget<TContext, TEntity>(sp), options));
        return this;
    }
}