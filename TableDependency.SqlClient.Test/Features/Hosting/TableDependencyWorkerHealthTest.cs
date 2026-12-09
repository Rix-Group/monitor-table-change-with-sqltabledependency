using Microsoft.Extensions.Diagnostics.HealthChecks;

using TableDependency.SqlClient.Hosting;

namespace TableDependency.SqlClient.Test.Features.Hosting;

public class TableDependencyWorkerHealthTest
{
    [Fact]
    public async Task Fault_ReportsFailureStatusWithReason_AndRecoverClearsIt()
    {
        // ARRANGE
        var health = new TableDependencyWorkerHealth(HealthStatus.Degraded);
        var context = new HealthCheckContext();

        // ACT
        health.Fault("listener down");
        var faulted = await health.CheckHealthAsync(context, TestContext.Current.CancellationToken);
        health.Recover();
        var recovered = await health.CheckHealthAsync(context, TestContext.Current.CancellationToken);

        // ASSERT
        Assert.Equal(HealthStatus.Degraded, faulted.Status);
        Assert.Equal("listener down", faulted.Description);
        Assert.Equal(HealthStatus.Healthy, recovered.Status);
        Assert.Null(health.Reason);
    }
}