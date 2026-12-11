using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace TableDependency.SqlClient.EntityFrameworkCore.Hosting;

internal static class EntityContexts
{
    /// <summary>
    /// The scope's <typeparamref name="TContext"/> when one is registered, which the scope disposes; otherwise a new one from the factory, which the caller disposes (<c>Owned</c>).
    /// </summary>
    public static async Task<(TContext Context, bool Owned)> CreateAsync<TContext>(IServiceProvider scope, CancellationToken ct) where TContext : DbContext
    {
        if (scope.GetService<TContext>() is { } scoped)
            return (scoped, false);

        var factory = scope.GetService<IDbContextFactory<TContext>>()
            ?? throw new InvalidOperationException($"Register {typeof(TContext).Name} with AddDbContext or AddDbContextFactory to listen to its entities.");
        return (await factory.CreateDbContextAsync(ct), true);
    }
}