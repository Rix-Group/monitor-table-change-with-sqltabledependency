using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace TableDependency.SqlClient.Hosting;

/// <summary>Receives the health transitions of a <see cref="SqlTableDependencyWorker{TEntity}"/>. Implement it to forward them to an existing health system; <see cref="TableDependencyWorkerHealth"/> is the default.</summary>
public interface ITableDependencyWorkerHealth
{
    /// <summary>Marks the worker unhealthy with a reason.</summary>
    public void Fault(string reason);

    /// <summary>Marks the worker healthy again: a listener is connected.</summary>
    public void Recover();
}

/// <summary>Worker-controlled health check. Register it with <c>AddHealthChecks().AddCheck&lt;TableDependencyWorkerHealth&gt;(...)</c> (or derive a type per worker) and inject it into the worker.</summary>
public class TableDependencyWorkerHealth(HealthStatus failureStatus = HealthStatus.Unhealthy) : ITableDependencyWorkerHealth, IHealthCheck
{
    private readonly HealthStatus _failureStatus = failureStatus;
    private volatile string? _reason;
    private volatile bool _isHealthy = true;

    public bool IsHealthy => _isHealthy;

    public string? Reason => _reason;

    public void Fault(string reason)
    {
        _reason = reason;
        _isHealthy = false;
    }

    public void Recover()
    {
        _reason = null;
        _isHealthy = true;
    }

    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
        => Task.FromResult(_isHealthy ? HealthCheckResult.Healthy() : new HealthCheckResult(_failureStatus, _reason));
}