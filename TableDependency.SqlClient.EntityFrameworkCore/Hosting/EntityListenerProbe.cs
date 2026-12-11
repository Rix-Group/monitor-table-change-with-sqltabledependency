using Microsoft.EntityFrameworkCore;
using TableDependency.SqlClient.Hosting;

namespace TableDependency.SqlClient.EntityFrameworkCore.Hosting;

/// <summary>Checks the DbContext's database is reachable before each listener start.</summary>
internal sealed class EntityListenerProbe<TContext, TEntity>(EntityListenerTarget<TContext, TEntity> target) : ISqlServerProbe
    where TContext : DbContext where TEntity : class
{
    public Task ThrowIfOfflineAsync(CancellationToken ct) => new SqlConnectionProbe(target.ConnectionString).ThrowIfOfflineAsync(ct);
}