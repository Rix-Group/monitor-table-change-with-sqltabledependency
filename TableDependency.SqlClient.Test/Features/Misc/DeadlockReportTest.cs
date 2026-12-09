using Microsoft.Data.SqlClient;
using TableDependency.SqlClient.Test.Support;

namespace TableDependency.SqlClient.Test.Features.Misc;

// Forces a real deadlock, so the helper that captures one for a failing test is known to work before it is needed.
public sealed class DeadlockReportTest(DatabaseFixture databaseFixture) : SqlTableDependencyBaseTest(databaseFixture)
{
    private const string First = nameof(DeadlockReportTest) + "A";
    private const string Second = nameof(DeadlockReportTest) + "B";

    public override async ValueTask InitializeAsync()
        => await RunAsync($"IF OBJECT_ID('{First}') IS NOT NULL DROP TABLE [{First}]; IF OBJECT_ID('{Second}') IS NOT NULL DROP TABLE [{Second}]; CREATE TABLE [{First}] ([Id] INT PRIMARY KEY, [V] INT); CREATE TABLE [{Second}] ([Id] INT PRIMARY KEY, [V] INT); INSERT INTO [{First}] VALUES (1, 0); INSERT INTO [{Second}] VALUES (1, 0);");

    public override async ValueTask DisposeAsync()
        => await RunAsync($"IF OBJECT_ID('{First}') IS NOT NULL DROP TABLE [{First}]; IF OBJECT_ID('{Second}') IS NOT NULL DROP TABLE [{Second}];");

    [Fact]
    public async Task ExecuteAsync_DeadlockVictim_FailsWithTheServersDeadlockReport()
    {
        // ARRANGE - one session holds First and wants Second; the helper's statement holds Second and wants First.
        var ct = TestContext.Current.CancellationToken;
        await using var holder = new SqlConnection(ConnectionString);
        await holder.OpenAsync(ct);
        await using var transaction = (SqlTransaction)await holder.BeginTransactionAsync(ct);
        await using (var lockFirst = new SqlCommand($"UPDATE [{First}] SET V = 1 WHERE Id = 1;", holder, transaction))
            await lockFirst.ExecuteNonQueryAsync(ct);

        // ACT - the helper locks Second, pauses so the holder can queue behind it, then reaches for First; the helper is the cheaper victim.
        var victim = DeadlockReport.ExecuteAsync(ConnectionString,
            $"SET DEADLOCK_PRIORITY LOW; BEGIN TRAN; UPDATE [{Second}] SET V = 2 WHERE Id = 1; WAITFOR DELAY '00:00:01'; UPDATE [{First}] SET V = 2 WHERE Id = 1; COMMIT;", ct);
        await Task.Delay(TimeSpan.FromMilliseconds(300), ct);
        await using (var lockSecond = new SqlCommand($"UPDATE [{Second}] SET V = 1 WHERE Id = 1;", holder, transaction))
            await lockSecond.ExecuteNonQueryAsync(ct);
        await transaction.CommitAsync(ct);
        var error = await Record.ExceptionAsync(() => victim);

        // ASSERT - the failure names the statement and carries a report with both sessions' locks.
        var failure = Assert.IsType<InvalidOperationException>(error);
        Assert.Equal(1205, Assert.IsType<SqlException>(failure.InnerException).Number);
        Assert.Contains("<deadlock>", failure.Message);
        Assert.Contains(First, failure.Message);
        Assert.Contains(Second, failure.Message);
    }

    private async Task RunAsync(string sql)
    {
        await using var connection = new SqlConnection(ConnectionString);
        await connection.OpenAsync(CancellationToken.None);
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        await command.ExecuteNonQueryAsync(CancellationToken.None);
    }
}