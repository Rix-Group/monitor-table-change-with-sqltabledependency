using System.Threading;
using System.Threading.Tasks;

namespace TableDependency.SqlClient.Hosting;

/// <summary>Checks that SQL Server is reachable before <see cref="SqlTableDependencyWorker{TEntity}"/> builds a listener. Implement it to reuse an existing heartbeat or connection check; <see cref="SqlConnectionProbe"/> is the default.</summary>
public interface ISqlServerProbe
{
    /// <summary>Completes when the database is reachable; otherwise throws the underlying error so the worker can log and retry it.</summary>
    public Task ThrowIfOfflineAsync(CancellationToken ct);
}