using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using Microsoft.Data.SqlClient;
using TableDependency.SqlClient.Base.Enums;
using TableDependency.SqlClient.Test.Support;
using Testcontainers.MsSql;

namespace TableDependency.SqlClient.Test.Features.Recovery;

// Own container: restarting the shared fixture's server would break every test running in parallel.
public sealed class SqlServerRestartTest : IAsyncLifetime
{
    private const string Database = "RestartDB";
    private const string TableName = "RestartModel";

    private sealed class RestartModel
    {
        public int Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    private MsSqlContainer _container = null!;
    private string _connectionString = string.Empty;

    public async ValueTask InitializeAsync()
    {
        // A fixed host port, so the listener's connection string still points at the server after the restart.
        _container = new MsSqlBuilder("mcr.microsoft.com/mssql/server:latest").WithPortBinding(FreePort(), MsSqlBuilder.MsSqlPort).Build();
        await _container.StartAsync(TestContext.Current.CancellationToken);
        await SqlServerStartup.WaitUntilSettledAsync(_container.GetConnectionString(), TestContext.Current.CancellationToken);

        await ExecuteAsync(_container.GetConnectionString(), $"CREATE DATABASE [{Database}]; ALTER DATABASE [{Database}] SET ENABLE_BROKER;");
        _connectionString = new SqlConnectionStringBuilder(_container.GetConnectionString()) { InitialCatalog = Database }.ConnectionString;
        await ExecuteAsync(_connectionString, $"CREATE TABLE [{TableName}] ([Id] INT IDENTITY(1, 1) NOT NULL PRIMARY KEY, [Name] NVARCHAR(100) NOT NULL);");
    }

    public async ValueTask DisposeAsync() => await _container.DisposeAsync();

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Listener_KeepsDeliveringAcrossASqlServerRestart(bool persisted)
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var received = new ConcurrentQueue<string>();
        var statuses = new ConcurrentQueue<TableDependencyStatus>();
        await using var dependency = await SqlTableDependency<RestartModel>.CreateSqlTableDependencyAsync(
            _connectionString, tableName: TableName, persistentId: persisted ? $"restart_{Guid.NewGuid():N}" : null, ct: ct);
        dependency.ReconnectTimeout = TimeSpan.FromMinutes(5);
        dependency.OnChanged += e => received.Enqueue(e.Entity.Name);
        dependency.OnStatusChanged += e => statuses.Enqueue(e.Status);
        await dependency.StartAsync(ct: ct);

        await ExecuteAsync(_connectionString, $"INSERT INTO [{TableName}] (Name) VALUES ('before');");
        Assert.True(await PollAsync(() => received.Contains("before"), TimeSpan.FromSeconds(30), ct));

        // ACT
        await _container.StopAsync(ct);
        await _container.StartAsync(ct);
        await SqlServerStartup.WaitUntilSettledAsync(_container.GetConnectionString(), ct);
        await PollAsync(() => TryExecute($"INSERT INTO [{TableName}] (Name) VALUES ('after');"), TimeSpan.FromMinutes(2), ct);

        // ASSERT
        Assert.True(await PollAsync(() => received.Contains("after"), TimeSpan.FromMinutes(3), ct),
            $"No change delivered after the restart. Statuses: {string.Join(", ", statuses)}.");
        Assert.Contains(TableDependencyStatus.Reconnecting, statuses);
        Assert.DoesNotContain(TableDependencyStatus.StopDueToError, statuses);
        Assert.Equal(TableDependencyStatus.WaitingForNotification, dependency.Status);

        await dependency.StopAsync();
        if (persisted)
            await dependency.DropDatabaseObjectsAsync();
    }

    private bool TryExecute(string sql)
    {
        try
        {
            using var connection = new SqlConnection(new SqlConnectionStringBuilder(_connectionString) { Pooling = false, ConnectTimeout = 5 }.ConnectionString);
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            command.ExecuteNonQuery();
            return true;
        }
        catch (SqlException)
        {
            return false;
        }
    }

    // Through DeadlockReport, so a deadlock here (seen once in CI on the first insert) fails with the server's report instead of only "deadlock victim".
    private static Task ExecuteAsync(string connectionString, string sql)
        => DeadlockReport.ExecuteAsync(connectionString, sql, TestContext.Current.CancellationToken);

    private static async Task<bool> PollAsync(Func<bool> condition, TimeSpan timeout, CancellationToken ct)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            if (condition())
                return true;
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
        }
        return condition();
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}