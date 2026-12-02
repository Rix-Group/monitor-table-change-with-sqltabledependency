using System.Collections.Concurrent;
using Microsoft.Data.SqlClient;
using TableDependency.SqlClient.Base.Enums;

namespace TableDependency.SqlClient.Test.Features.Recovery;

// A deploy that changes the model must not lose changes made while the listener was stopped (missed BatchPosted in GreytPlains, Dec 2026).
public class PersistedContractVersioningTest(DatabaseFixture databaseFixture) : SqlTableDependencyBaseTest(databaseFixture)
{
    private const string TableName = nameof(PersistedContractVersioningTest);

    private sealed class WideModel
    {
        public string Name { get; set; } = string.Empty;
        public string? Extra { get; set; }
    }

    private sealed class NarrowModel
    {
        public string Name { get; set; } = string.Empty;
    }

    public override async ValueTask InitializeAsync()
        => await ExecuteAsync($"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}];"
            + $"CREATE TABLE [{TableName}] ([Id] INT IDENTITY(1, 1) NOT NULL PRIMARY KEY, [Name] NVARCHAR(100) NOT NULL, [Extra] NVARCHAR(100) NULL);");

    public override async ValueTask DisposeAsync()
        => await ExecuteAsync($"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}];");

    [Fact]
    public async Task Restart_WithAnAddedColumn_DeliversChangesQueuedWhileTheListenerWasStopped()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var persistentId = NewId();
        await StartAndStopAsync<NarrowModel>(persistentId, ct);
        await ExecuteAsync($"INSERT INTO [{TableName}] (Name, Extra) VALUES ('queued during deploy', 'x');");

        var received = new ConcurrentQueue<WideModel>();
        await using var dependency = await CreateAsync<WideModel>(persistentId, ct);
        dependency.OnChanged += e => received.Enqueue(e.Entity);

        try
        {
            // ACT
            await dependency.StartAsync(ct: ct);
            await ExecuteAsync($"INSERT INTO [{TableName}] (Name, Extra) VALUES ('after deploy', 'y');");

            // ASSERT
            Assert.True(await PollUntilAsync(() => Task.FromResult(received.Count >= 2), TimeSpan.FromSeconds(30), ct), $"Received: {string.Join(", ", received.Select(r => r.Name))}");
            Assert.Contains(received, r => r is { Name: "queued during deploy", Extra: null });
            Assert.Contains(received, r => r is { Name: "after deploy", Extra: "y" });
        }
        finally
        {
            await StopAndDropAsync(dependency);
        }
    }

    [Fact]
    public async Task Restart_WithARemovedColumn_DeliversChangesQueuedWhileTheListenerWasStopped()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var persistentId = NewId();
        await StartAndStopAsync<WideModel>(persistentId, ct);
        await ExecuteAsync($"INSERT INTO [{TableName}] (Name, Extra) VALUES ('queued during deploy', 'dropped');");

        var received = new ConcurrentQueue<string>();
        var stoppedWithError = false;
        await using var dependency = await CreateAsync<NarrowModel>(persistentId, ct);
        dependency.OnChanged += e => received.Enqueue(e.Entity.Name);
        dependency.OnStatusChanged += e => stoppedWithError |= e.Status is TableDependencyStatus.StopDueToError;

        try
        {
            // ACT
            await dependency.StartAsync(ct: ct);

            // ASSERT
            Assert.True(await PollUntilAsync(() => Task.FromResult(received.Contains("queued during deploy")), TimeSpan.FromSeconds(30), ct));
            Assert.False(stoppedWithError);
        }
        finally
        {
            await StopAndDropAsync(dependency);
        }
    }

    [Fact]
    public async Task OldContractVersion_IsKeptUntilItsNotificationsAreDeliveredThenRetiredOnTheNextStart()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var persistentId = NewId();
        var naming = await StartAndStopAsync<NarrowModel>(persistentId, ct);
        await ExecuteAsync($"INSERT INTO [{TableName}] (Name) VALUES ('queued');");

        var received = new ConcurrentQueue<string>();
        await using (var upgraded = await CreateAsync<WideModel>(persistentId, ct))
        {
            upgraded.OnChanged += e => received.Enqueue(e.Entity.Name);
            await upgraded.StartAsync(ct: ct);
            var contractsWhileQueued = await CountContractsAsync(naming);
            Assert.True(await PollUntilAsync(() => Task.FromResult(received.Contains("queued")), TimeSpan.FromSeconds(30), ct));
            await upgraded.StopAsync();
            Assert.Equal(2, contractsWhileQueued);
        }

        await using var restarted = await CreateAsync<WideModel>(persistentId, ct);
        restarted.OnChanged += e => received.Enqueue(e.Entity.Name);

        try
        {
            // ACT
            await restarted.StartAsync(ct: ct);
            var health = await restarted.CheckDatabaseObjectsAsync(ct);
            await ExecuteAsync($"INSERT INTO [{TableName}] (Name) VALUES ('after retire');");

            // ASSERT
            Assert.Equal(1, await CountContractsAsync(naming));
            Assert.Equal(0, await CountOrphanMessageTypesAsync(naming));
            Assert.True(health.IsHealthy, string.Join(", ", health.Remaining) + health.RepairError);
            Assert.True(await PollUntilAsync(() => Task.FromResult(received.Contains("after retire")), TimeSpan.FromSeconds(30), ct));
        }
        finally
        {
            await StopAndDropAsync(restarted);
        }
    }

    [Fact]
    public async Task Start_OverAnUnversionedContractFromAnOlderRelease_RetiresIt()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var persistentId = NewId();
        var naming = await StartAndStopAsync<NarrowModel>(persistentId, ct);
        await ExecuteAsync($"CREATE CONTRACT [{naming}] ([{naming}/StartMessage/Insert] SENT BY INITIATOR, [{naming}/Name] SENT BY INITIATOR, [{naming}/EndMessage] SENT BY INITIATOR);"
            + $"ALTER SERVICE [{naming}_Receiver] (ADD CONTRACT [{naming}]);");

        var received = new ConcurrentQueue<string>();
        await using var dependency = await CreateAsync<NarrowModel>(persistentId, ct);
        dependency.OnChanged += e => received.Enqueue(e.Entity.Name);

        try
        {
            // ACT
            await dependency.StartAsync(ct: ct);
            await ExecuteAsync($"INSERT INTO [{TableName}] (Name) VALUES ('after upgrade');");

            // ASSERT
            Assert.Equal(0, await CountAsync($"SELECT COUNT(*) FROM sys.service_contracts WHERE name = N'{naming}'"));
            Assert.Equal(1, await CountContractsAsync(naming));
            Assert.True(await PollUntilAsync(() => Task.FromResult(received.Contains("after upgrade")), TimeSpan.FromSeconds(30), ct));
        }
        finally
        {
            await StopAndDropAsync(dependency);
        }
    }

    [Fact]
    public async Task DropDatabaseObjects_WithTwoContractVersions_RemovesEveryVersionAndMessageType()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var persistentId = NewId();
        var naming = await StartAndStopAsync<NarrowModel>(persistentId, ct);
        await ExecuteAsync($"INSERT INTO [{TableName}] (Name) VALUES ('keeps the old version alive');");
        await using var dependency = await CreateAsync<WideModel>(persistentId, ct);
        dependency.OnChanged += _ => { };
        await dependency.StartAsync(ct: ct);
        await dependency.StopAsync();

        // ACT
        await dependency.DropDatabaseObjectsAsync();

        // ASSERT
        Assert.Equal(0, await CountContractsAsync(naming));
        Assert.Equal(0, await CountAsync($"SELECT COUNT(*) FROM sys.service_message_types WHERE LEFT(name, LEN(N'{naming}/')) = N'{naming}/'"));
        Assert.True(await AreAllDbObjectDisposedAsync(naming, ct));
    }

    [Fact]
    public async Task Start_WithAnotherListenerWhoseIdExtendsOursLikeAVersion_LeavesItsObjectsAlone()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var persistentId = NewId();
        var received = new ConcurrentQueue<string>();
        await using var other = await CreateAsync<WideModel>($"{persistentId}_vabcdef12", ct);
        other.OnChanged += e => received.Enqueue(e.Entity.Name);
        await other.StartAsync(ct: ct);

        try
        {
            // ACT
            var naming = await StartAndStopAsync<NarrowModel>(persistentId, ct);
            await using (var dropping = await CreateAsync<NarrowModel>(persistentId, ct))
                await dropping.DropDatabaseObjectsAsync();
            await ExecuteAsync($"INSERT INTO [{TableName}] (Name) VALUES ('still delivered');");

            // ASSERT
            Assert.True(await PollUntilAsync(() => Task.FromResult(received.Contains("still delivered")), TimeSpan.FromSeconds(30), ct));
            Assert.Equal(0, await CountContractsAsync(naming));
        }
        finally
        {
            await StopAndDropAsync(other);
        }
    }

    [Theory]
    [InlineData(false)] // same build twice, e.g. a second replica or a local run against a shared database
    [InlineData(true)] // old and new build overlapping during a deploy that adds a column
    public async Task TwoPersistedListenersWithTheSameId_DeliverEveryChangeOnceAndNeverBreakHostWrites(bool differentModels)
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var persistentId = NewId();
        var received = new ConcurrentQueue<string>();
        var errors = new ConcurrentQueue<string>();

        await using var first = await CreateAsync<NarrowModel>(persistentId, ct);
        first.OnChanged += e => received.Enqueue(e.Entity.Name);
        first.OnStatusChanged += e => { if (e.Status is TableDependencyStatus.StopDueToError) errors.Enqueue("first stopped"); };
        await first.StartAsync(ct: ct);

        IAsyncDisposable second;
        if (differentModels)
        {
            var wide = await CreateAsync<WideModel>(persistentId, ct);
            wide.OnChanged += e => received.Enqueue(e.Entity.Name);
            wide.OnStatusChanged += e => { if (e.Status is TableDependencyStatus.StopDueToError) errors.Enqueue("second stopped"); };
            await wide.StartAsync(ct: ct);
            second = wide;
        }
        else
        {
            var narrow = await CreateAsync<NarrowModel>(persistentId, ct);
            narrow.OnChanged += e => received.Enqueue(e.Entity.Name);
            narrow.OnStatusChanged += e => { if (e.Status is TableDependencyStatus.StopDueToError) errors.Enqueue("second stopped"); };
            await narrow.StartAsync(ct: ct);
            second = narrow;
        }

        try
        {
            // ACT
            List<Exception> writeFailures = [];
            for (var i = 0; i < 10; i++)
            {
                if (await Record.ExceptionAsync(() => ExecuteAsync($"INSERT INTO [{TableName}] (Name) VALUES ('row {i}');")) is { } failure)
                    writeFailures.Add(failure);
            }

            await PollUntilAsync(() => Task.FromResult(received.Count >= 10), TimeSpan.FromSeconds(30), ct);

            // ASSERT
            Assert.Empty(writeFailures);
            Assert.Empty(errors);
            Assert.Equal(Enumerable.Range(0, 10).Select(i => $"row {i}").Order(), received.Order());
        }
        finally
        {
            await first.StopAsync();
            await second.DisposeAsync();
            await first.DropDatabaseObjectsAsync();
        }
    }

    private static string NewId() => $"ver_{Guid.NewGuid():N}";

    private Task<SqlTableDependency<T>> CreateAsync<T>(string persistentId, CancellationToken ct) where T : class, new()
        => SqlTableDependency<T>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, persistentId: persistentId, ct: ct);

    private async Task<string> StartAndStopAsync<T>(string persistentId, CancellationToken ct) where T : class, new()
    {
        await using var dependency = await CreateAsync<T>(persistentId, ct);
        dependency.OnChanged += _ => { };
        await dependency.StartAsync(ct: ct);
        await dependency.StopAsync();
        return dependency.NamingPrefix;
    }

    private static async Task StopAndDropAsync<T>(SqlTableDependency<T> dependency) where T : class, new()
    {
        await dependency.StopAsync();
        await dependency.DropDatabaseObjectsAsync();
    }

    private Task<int> CountContractsAsync(string naming)
        => CountAsync($"SELECT COUNT(*) FROM sys.service_contracts WHERE name = N'{naming}' OR (LEN(name) = LEN(N'{naming}') + 10 AND LEFT(name, LEN(N'{naming}_v')) = N'{naming}_v')");

    private Task<int> CountOrphanMessageTypesAsync(string naming)
        => CountAsync($"""
            SELECT COUNT(*) FROM sys.service_message_types mt
            WHERE LEFT(mt.name, LEN(N'{naming}/')) = N'{naming}/'
                AND NOT EXISTS (SELECT 1 FROM sys.service_contract_message_usages u WHERE u.message_type_id = mt.message_type_id)
            """);

    private async Task<int> CountAsync(string sql)
    {
        await using var sqlConnection = new SqlConnection(ConnectionString);
        await sqlConnection.OpenAsync(CancellationToken.None);
        await using var sqlCommand = sqlConnection.CreateCommand();
        sqlCommand.CommandText = sql;
        return (int)(await sqlCommand.ExecuteScalarAsync(CancellationToken.None))!;
    }

    private async Task ExecuteAsync(string sql)
    {
        await using var sqlConnection = new SqlConnection(ConnectionString);
        await sqlConnection.OpenAsync(CancellationToken.None);
        await using var sqlCommand = sqlConnection.CreateCommand();
        sqlCommand.CommandText = sql;
        await sqlCommand.ExecuteNonQueryAsync(CancellationToken.None);
    }
}