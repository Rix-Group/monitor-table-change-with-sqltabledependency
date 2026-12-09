using Microsoft.Data.SqlClient;
using TableDependency.SqlClient.Test.Support;

namespace TableDependency.SqlClient.Test.Features.Misc;

// A transaction named like SQL Server's own startup batch stands in for it, since that batch does not run on every host.
public sealed class SqlServerStartupTest(DatabaseFixture databaseFixture) : SqlTableDependencyBaseTest(databaseFixture)
{
    [Fact]
    public async Task WaitUntilSettledAsync_WaitsWhileAStartupBatchRuns_AndReturnsOnceItEnds()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        await using var batch = new SqlConnection(ConnectionString);
        await batch.OpenAsync(ct);
        await using (var begin = new SqlCommand($"BEGIN TRANSACTION {SqlServerStartup.StartupBatchTransaction};", batch))
            await begin.ExecuteNonQueryAsync(ct);

        // ACT
        var wait = SqlServerStartup.WaitUntilSettledAsync(ConnectionString, ct);
        await Task.Delay(TimeSpan.FromSeconds(3), ct);
        var waitedWhileRunning = !wait.IsCompleted;

        await using (var commit = new SqlCommand("COMMIT;", batch))
            await commit.ExecuteNonQueryAsync(ct);
        await wait.WaitAsync(TimeSpan.FromSeconds(30), ct);

        // ASSERT
        Assert.True(waitedWhileRunning, "The wait returned while the startup batch was still running.");
    }

    [Fact]
    public async Task WaitUntilSettledAsync_ASettledServer_ReturnsPromptly()
    {
        // ACT
        var wait = SqlServerStartup.WaitUntilSettledAsync(ConnectionString, TestContext.Current.CancellationToken);

        // ASSERT
        await wait.WaitAsync(TimeSpan.FromSeconds(15), TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task WaitUntilSettledAsync_ABatchThatNeverEnds_FailsAfterItsTimeout()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        await using var batch = new SqlConnection(ConnectionString);
        await batch.OpenAsync(ct);
        await using (var begin = new SqlCommand($"BEGIN TRANSACTION {SqlServerStartup.StartupBatchTransaction};", batch))
            await begin.ExecuteNonQueryAsync(ct);

        // ACT
        var error = await Record.ExceptionAsync(() => SqlServerStartup.WaitUntilSettledAsync(ConnectionString, ct, TimeSpan.FromSeconds(3)));

        // ASSERT
        Assert.IsType<TimeoutException>(error);
    }
}