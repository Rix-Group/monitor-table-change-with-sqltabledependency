using Microsoft.Data.SqlClient;
using TableDependency.SqlClient.Base.Enums;
using TableDependency.SqlClient.Streaming;

namespace TableDependency.SqlClient.Test.Features.Streaming;

public sealed class ChangeStreamDatabaseTest(DatabaseFixture databaseFixture) : SqlTableDependencyBaseTest(databaseFixture)
{
    private const string TableName = nameof(ChangeStreamDatabaseTest);

    private sealed class Model
    {
        public int Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    public override async ValueTask InitializeAsync() => await ExecuteAsync($"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}]; CREATE TABLE [{TableName}] ([Id] INT IDENTITY(1, 1) NOT NULL PRIMARY KEY, [Name] NVARCHAR(100) NOT NULL);", TestContext.Current.CancellationToken);

    public override async ValueTask DisposeAsync() => await ExecuteAsync($"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}];", CancellationToken.None);

    [Fact]
    public async Task PersistedStream_LeftBeforeProcessing_RedeliversThenCommitsOnceProcessed()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var persistentId = $"stream_{Guid.NewGuid():N}";
        string naming;
        await using (var deploy = await CreateAsync(persistentId, ct))
        {
            deploy.OnChanged += _ => { };
            await deploy.StartAsync(timeout: 60, watchdogTimeout: 120, ct: ct);
            naming = deploy.NamingPrefix;
        }

        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name]) VALUES (N'streamed');", ct);

        // ACT
        Guid? abandonedId = null;
        await using (var first = await CreateAsync(persistentId, ct))
        {
            var stopped = WaitForStatus(first, TableDependencyStatus.StopDueToError);
            var stream = first.ReadChangesAsync(ct);
            await first.StartAsync(timeout: 60, watchdogTimeout: 120, ct: ct);

            await foreach (var change in stream.WithCancellation(ct))
            {
                abandonedId = change.ChangeId;
                break;
            }

            await stopped.WaitAsync(TimeSpan.FromSeconds(20), ct);
        }

        Guid? processedId = null;
        var second = await CreateAsync(persistentId, ct);
        try
        {
            var stream = second.ReadChangesAsync(ct);
            await second.StartAsync(timeout: 60, watchdogTimeout: 120, ct: ct);
            Task? stopping = null;

            await foreach (var change in stream.WithCancellation(ct))
            {
                processedId = change.ChangeId;

                // The stop waits for this change to be acknowledged, which happens when the loop asks for the next one.
                stopping ??= Task.Run(second.StopAsync, ct);
            }

            await stopping!.WaitAsync(TimeSpan.FromSeconds(20), ct);
        }
        finally
        {
            await second.DisposeAsync();
        }

        var queued = await CountReceiverMessagesAsync(naming, ct);
        await using (var cleanup = await CreateAsync(persistentId, ct))
            await cleanup.DropDatabaseObjectsAsync();

        // ASSERT
        Assert.NotNull(abandonedId);
        Assert.Equal(abandonedId, processedId);
        Assert.Equal(0, queued);
    }

    [Fact]
    public async Task Batches_FromARealListener_GroupChangesAndLoseNone()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        await using var listener = await SqlTableDependency<Model>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, ct: ct);
        var stream = listener.ReadChangeBatchesAsync(10, TimeSpan.FromSeconds(2), ct);
        await listener.StartAsync(timeout: 60, watchdogTimeout: 120, ct: ct);
        List<string[]> batches = [];

        // ACT
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name]) VALUES (N'1'), (N'2'), (N'3'), (N'4'), (N'5');", ct);
        await foreach (var batch in stream.WithCancellation(ct))
        {
            batches.Add([.. batch.Select(c => c.Entity.Name)]);
            if (batches.Sum(b => b.Length) >= 5)
                break;
        }

        // ASSERT
        Assert.Equal(["1", "2", "3", "4", "5"], batches.SelectMany(b => b).Order());
        Assert.True(batches.Count < 5, $"Expected the five changes grouped, got {batches.Count} batches.");
    }

    [Fact]
    public async Task PersistedStream_CancelledWhileIdle_LaterChangeIsKeptNotCommitted()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var persistentId = $"stream_{Guid.NewGuid():N}";
        using var streamCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        string naming;
        var listener = await CreateAsync(persistentId, ct);
        try
        {
            naming = listener.NamingPrefix;
            var stopped = WaitForStatus(listener, TableDependencyStatus.StopDueToError);
            var waiting = WaitForStatus(listener, TableDependencyStatus.WaitingForNotification);
            var stream = listener.ReadChangesAsync(streamCts.Token);
            await listener.StartAsync(timeout: 60, watchdogTimeout: 120, ct: ct);
            var consume = Task.Run(async () => { await foreach (var _ in stream) { } }, ct);
            await waiting.WaitAsync(TimeSpan.FromSeconds(20), ct);
            await streamCts.CancelAsync();
            await Record.ExceptionAsync(() => consume.WaitAsync(TimeSpan.FromSeconds(5), ct));

            // ACT
            await ExecuteAsync($"INSERT INTO [{TableName}] ([Name]) VALUES (N'unread');", ct);
            await stopped.WaitAsync(TimeSpan.FromSeconds(20), ct);
        }
        finally
        {
            await listener.DisposeAsync();
        }

        var queued = await CountReceiverMessagesAsync(naming, ct);
        await using (var cleanup = await CreateAsync(persistentId, ct))
            await cleanup.DropDatabaseObjectsAsync();

        // ASSERT
        Assert.True(queued > 0, "The unread change was committed off the queue with no consumer.");
    }

    [Fact]
    public async Task Stream_StartAsyncFails_EndsTheStream()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        await using var listener = await SqlTableDependency<Model>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, ct: ct);
        var stream = listener.ReadChangesAsync(ct);
        var consume = Task.Run(async () => { await foreach (var _ in stream) { } }, ct);
        await ExecuteAsync($"DROP TABLE [{TableName}];", ct);

        // ACT
        var startError = await Record.ExceptionAsync(() => listener.StartAsync(timeout: 60, watchdogTimeout: 120, ct: ct));
        var ended = await Task.WhenAny(consume, Task.Delay(TimeSpan.FromSeconds(10), ct)) == consume;

        // ASSERT
        Assert.NotNull(startError);
        Assert.True(ended, "The stream kept waiting after StartAsync failed.");
    }

    [Fact]
    public async Task Stream_ListenerDisposedWithoutStarting_EndsTheStream()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var listener = await SqlTableDependency<Model>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, ct: ct);
        var stream = listener.ReadChangesAsync(ct);
        var consume = Task.Run(async () => { await foreach (var _ in stream) { } }, ct);

        // ACT
        await listener.DisposeAsync();
        var ended = await Task.WhenAny(consume, Task.Delay(TimeSpan.FromSeconds(10), ct)) == consume;

        // ASSERT
        Assert.True(ended, "The stream kept waiting after the listener was disposed.");
    }

    private Task<SqlTableDependency<Model>> CreateAsync(string persistentId, CancellationToken ct)
        => SqlTableDependency<Model>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, persistentId: persistentId, ct: ct);

    private static Task WaitForStatus(SqlTableDependency<Model> listener, TableDependencyStatus status)
    {
        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        listener.OnStatusChanged += e =>
        {
            if (e.Status == status)
                reached.TrySetResult();
        };
        return reached.Task;
    }

    private async Task ExecuteAsync(string sql, CancellationToken ct)
    {
        await using var sqlConnection = new SqlConnection(ConnectionString);
        await sqlConnection.OpenAsync(ct);

        await using var sqlCommand = sqlConnection.CreateCommand();
        sqlCommand.CommandText = sql;
        await sqlCommand.ExecuteNonQueryAsync(ct);
    }

    private async Task<int> CountReceiverMessagesAsync(string naming, CancellationToken ct)
    {
        await using var sqlConnection = new SqlConnection(ConnectionString);
        await sqlConnection.OpenAsync(ct);

        await using var sqlCommand = sqlConnection.CreateCommand();
        sqlCommand.CommandText = $"SELECT COUNT(*) FROM [{BrokerSchemaName}].[{naming}_Receiver] WITH (NOLOCK);";
        return (int)(await sqlCommand.ExecuteScalarAsync(ct))!;
    }
}