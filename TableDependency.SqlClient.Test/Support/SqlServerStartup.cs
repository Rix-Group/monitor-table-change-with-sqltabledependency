using Microsoft.Data.SqlClient;

namespace TableDependency.SqlClient.Test.Support;

/// <summary>Waits out SQL Server's own startup batch, which can still be running after a container reports ready and deadlocks with the first statements a test sends.</summary>
internal static class SqlServerStartup
{
    /// <summary>The transaction name SQL Server's startup batch runs under, as named by the CI deadlock report.</summary>
    public const string StartupBatchTransaction = "ExecuteSqlBatches";

    private static readonly TimeSpan PollInterval = TimeSpan.FromMilliseconds(500);
    private const int QuietPollsRequired = 4;

    /// <summary>Returns once no startup batch has been seen for <see cref="QuietPollsRequired"/> polls in a row, and throws <see cref="TimeoutException"/> if that never happens, rather than letting a test run against a server that is still configuring itself.</summary>
    public static async Task WaitUntilSettledAsync(string connectionString, CancellationToken ct, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromMinutes(2));
        var master = new SqlConnectionStringBuilder(connectionString) { InitialCatalog = "master" }.ConnectionString;
        var quietPolls = 0;

        while (quietPolls < QuietPollsRequired)
        {
            if (DateTime.UtcNow > deadline)
                throw new TimeoutException($"SQL Server's startup batch ({StartupBatchTransaction}) was still running after {timeout ?? TimeSpan.FromMinutes(2)}.");

            quietPolls = await IsStartupBatchRunningAsync(master, ct) ? 0 : quietPolls + 1;
            if (quietPolls < QuietPollsRequired)
                await Task.Delay(PollInterval, ct);
        }
    }

    private static async Task<bool> IsStartupBatchRunningAsync(string connectionString, CancellationToken ct)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = connection.CreateCommand();
        command.CommandText = "SELECT COUNT(*) FROM sys.dm_tran_active_transactions WHERE name = @name;";
        command.Parameters.AddWithValue("@name", StartupBatchTransaction);
        return (int)(await command.ExecuteScalarAsync(ct))! > 0;
    }
}