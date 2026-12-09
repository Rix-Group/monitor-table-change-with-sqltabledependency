using Microsoft.Data.SqlClient;

namespace TableDependency.SqlClient.Test.Support;

/// <summary>Runs test SQL and, if SQL Server picks it as a deadlock victim, fails with the server's deadlock report attached, because the container that saw the deadlock is gone once the run ends.</summary>
internal static class DeadlockReport
{
    private const int DeadlockVictim = 1205;

    public static async Task ExecuteAsync(string connectionString, string sql, CancellationToken ct)
    {
        var startedAt = DateTime.UtcNow.AddSeconds(-5);
        try
        {
            await using var connection = new SqlConnection(connectionString);
            await connection.OpenAsync(ct);
            await using var command = connection.CreateCommand();
            command.CommandText = sql;
            await command.ExecuteNonQueryAsync(ct);
        }
        catch (SqlException ex) when (ex.Number is DeadlockVictim)
        {
            var report = await ReadSinceAsync(connectionString, startedAt, CancellationToken.None);
            throw new InvalidOperationException($"Deadlock victim running: {sql}{Environment.NewLine}Deadlock report:{Environment.NewLine}{report ?? "(none found in system_health)"}", ex);
        }
    }

    /// <summary>Reads the newest deadlock report the system_health session recorded since <paramref name="sinceUtc"/>, from its ring buffer, which is written as the deadlock is resolved.</summary>
    public static async Task<string?> ReadSinceAsync(string connectionString, DateTime sinceUtc, CancellationToken ct)
    {
        try
        {
            await using var connection = new SqlConnection(new SqlConnectionStringBuilder(connectionString) { InitialCatalog = "master" }.ConnectionString);
            await connection.OpenAsync(ct);
            await using var command = connection.CreateCommand();
            command.CommandText = """
                SELECT TOP (1) e.n.query('.').value('.', 'nvarchar(max)') AS report, CAST(e.n.query('data[@name="xml_report"]/value/deadlock') AS nvarchar(max)) AS graph
                FROM (SELECT CAST(t.target_data AS XML) AS x
                      FROM sys.dm_xe_session_targets t
                      JOIN sys.dm_xe_sessions s ON s.address = t.event_session_address
                      WHERE s.name = N'system_health' AND t.target_name = N'ring_buffer') AS rb
                CROSS APPLY rb.x.nodes('RingBufferTarget/event[@name="xml_deadlock_report"]') AS e(n)
                WHERE e.n.value('@timestamp', 'datetime2') >= @since
                ORDER BY e.n.value('@timestamp', 'datetime2') DESC;
                """;
            command.Parameters.AddWithValue("@since", sinceUtc);
            await using var reader = await command.ExecuteReaderAsync(ct);
            return await reader.ReadAsync(ct) ? reader.GetString(1) : null;
        }
        catch (Exception ex)
        {
            return $"(could not read the deadlock report: {ex.Message})";
        }
    }
}