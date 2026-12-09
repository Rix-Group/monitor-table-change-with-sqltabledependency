using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using TableDependency.SqlClient.Base.EventArgs;
using TableDependency.SqlClient.Base.Interfaces;

using TableDependency.SqlClient.Hosting;

namespace TableDependency.SqlClient.Test.Features.Hosting;

public sealed class TestEntity;

/// <summary>Concrete worker over a fake entity, exposing captured changes so the base loop can be exercised.</summary>
public sealed class TestWorker(
    ILogger logger,
    IHostApplicationLifetime lifetime,
    IServiceProvider serviceProvider,
    ISqlServerProbe probe,
    ITableDependencyBuilder<TestEntity> builder,
    TableDependencyWorkerHealth health) : SqlTableDependencyWorker<TestEntity>(logger, lifetime, serviceProvider, probe, builder, health)
{
    public List<RecordChangedEventArgs<TestEntity>> Handled { get; } = [];

    public Exception? HandlerFault { get; set; }

    public Exception? PoisonFault { get; set; }

    protected override string WorkerName => "Test Worker";

    protected override Task HandleChangeAsync(RecordChangedEventArgs<TestEntity> e, CancellationToken ct)
    {
        Handled.Add(e);
        return HandlerFault is null ? Task.CompletedTask : Task.FromException(HandlerFault);
    }

    protected override async Task OnPoisonChangeAsync(RecordChangedEventArgs<TestEntity> e, Exception exception, int attempts, CancellationToken ct)
    {
        if (PoisonFault is not null)
            throw PoisonFault;

        await base.OnPoisonChangeAsync(e, exception, attempts, ct);
    }
}