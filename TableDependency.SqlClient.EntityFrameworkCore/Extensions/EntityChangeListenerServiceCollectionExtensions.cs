using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace TableDependency.SqlClient.EntityFrameworkCore.Extensions;

public static class EntityChangeListenerServiceCollectionExtensions
{
    extension(IServiceCollection services)
    {
        /// <summary>
        /// Listens to tables of <typeparamref name="TContext"/>'s entities, each with a hosted worker that restarts it when it fails.
        /// <typeparamref name="TContext"/> must be registered with <c>AddDbContext</c> or <c>AddDbContextFactory</c>, and each listened entity must declare the listener's trigger with <see cref="EntityTypeBuilderExtensions.HasTableDependencyTrigger{TEntity}"/>.
        /// </summary>
        public IServiceCollection AddEntityChangeListener<TContext>(Action<EntityChangeListenerBuilder<TContext>> configure) where TContext : DbContext
        {
            ArgumentNullException.ThrowIfNull(configure);
            configure(new EntityChangeListenerBuilder<TContext>(services));
            return services;
        }
    }
}