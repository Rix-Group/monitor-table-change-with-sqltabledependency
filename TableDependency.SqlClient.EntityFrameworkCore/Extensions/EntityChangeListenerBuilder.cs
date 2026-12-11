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
        var options = new EntityChangeListenerOptions();
        configure?.Invoke(options);

        services.AddScoped<IEntityChangeHandler<TEntity>, THandler>();
        services.AddSingleton<EntityChangeListenerHealth<TEntity>>();
        services.AddHostedService(sp => ActivatorUtilities.CreateInstance<EntityChangeWorker<TContext, TEntity>>(sp, new EntityListenerTarget<TContext, TEntity>(sp), options));
        return this;
    }
}