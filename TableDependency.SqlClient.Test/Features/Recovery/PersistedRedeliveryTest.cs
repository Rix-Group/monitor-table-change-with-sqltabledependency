#region License

// TableDependency, SqlTableDependency
// Copyright (c) 2015-2020 Christian Del Bianco. All rights reserved.
//
// Permission is hereby granted, free of charge, to any person
// obtaining a copy of this software and associated documentation
// files (the "Software"), to deal in the Software without
// restriction, including without limitation the rights to use,
// copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the
// Software is furnished to do so, subject to the following
// conditions:
//
// The above copyright notice and this permission notice shall be
// included in all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND,
// EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES
// OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND
// NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT
// HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY,
// WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
// FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR
// OTHER DEALINGS IN THE SOFTWARE.

#endregion

using Microsoft.Data.SqlClient;
using TableDependency.SqlClient.Base.Enums;

namespace TableDependency.SqlClient.Test.Features.Recovery;

// A persisted receive is committed only after dispatch: a failed dispatch rolls back, and the change comes back with the same ChangeId.
public sealed class PersistedRedeliveryTest(DatabaseFixture databaseFixture) : SqlTableDependencyBaseTest(databaseFixture)
{
    private const string TableName = nameof(PersistedRedeliveryTest);
    private const int FailedDispatches = 7;

    private sealed class Model
    {
        public int Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    public override async ValueTask InitializeAsync() => await ExecuteAsync($"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}]; CREATE TABLE [{TableName}] ([Id] INT IDENTITY(1, 1) NOT NULL PRIMARY KEY, [Name] NVARCHAR(100) NOT NULL);", TestContext.Current.CancellationToken);

    public override async ValueTask DisposeAsync() => await ExecuteAsync($"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}];", CancellationToken.None);

    [Fact]
    public async Task PersistedListener_MoreThanFiveRollbacks_QueueStaysEnabledAndDeliversWithTheSameChangeId()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var persistentId = $"redeliver_{Guid.NewGuid():N}";
        var naming = await DeployAsync(persistentId, ct);

        // A queue deployed with poison handling on (as by hand or an old script) must be switched off by ensure.
        await ExecuteAsync($"ALTER QUEUE [{BrokerSchemaName}].[{naming}_Receiver] WITH POISON_MESSAGE_HANDLING (STATUS = ON);", ct);
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name]) VALUES (N'redelivered');", ct);
        List<Guid?> failedChangeIds = [];

        // ACT
        for (var attempt = 1; attempt <= FailedDispatches; attempt++)
        {
            var listener = await SqlTableDependency<Model>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, persistentId: persistentId, ct: ct);
            var stopped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            listener.OnChanged += e =>
            {
                failedChangeIds.Add(e.ChangeId);
                throw new InvalidOperationException("Subscriber failure.");
            };
            listener.OnStatusChanged += e =>
            {
                if (e.Status is TableDependencyStatus.StopDueToError)
                    stopped.TrySetResult();
            };

            try
            {
                await listener.StartAsync(timeout: 60, watchdogTimeout: 120, ct: ct);
                await stopped.Task.WaitAsync(TimeSpan.FromSeconds(20), ct);
            }
            finally
            {
                await listener.DisposeAsync();
            }

            Assert.Equal((0, 1), await ReadReceiverQueueAsync(naming, ct));
        }

        var (changeId, name) = await DeliverOnceAsync(persistentId, ct);

        // ASSERT
        Assert.Equal(FailedDispatches, failedChangeIds.Count);
        Assert.Equal("redelivered", name);
        Assert.NotNull(changeId);
        Assert.All(failedChangeIds, id => Assert.Equal(changeId, id));
    }

    // Starts and stops a persisted listener so its objects exist, and returns their naming.
    private async Task<string> DeployAsync(string persistentId, CancellationToken ct)
    {
        await using var listener = await SqlTableDependency<Model>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, persistentId: persistentId, ct: ct);
        listener.OnChanged += _ => { };
        await listener.StartAsync(timeout: 60, watchdogTimeout: 120, ct: ct);
        return listener.NamingPrefix;
    }

    // Starts a persisted listener that accepts the next change, then drops the objects.
    private async Task<(Guid? ChangeId, string Name)> DeliverOnceAsync(string persistentId, CancellationToken ct)
    {
        var delivered = new TaskCompletionSource<(Guid?, string)>(TaskCreationOptions.RunContinuationsAsynchronously);
        var listener = await SqlTableDependency<Model>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, persistentId: persistentId, ct: ct);
        listener.OnChanged += e => delivered.TrySetResult((e.ChangeId, e.Entity.Name));
        try
        {
            await listener.StartAsync(timeout: 60, watchdogTimeout: 120, ct: ct);
            return await delivered.Task.WaitAsync(TimeSpan.FromSeconds(20), ct);
        }
        finally
        {
            await listener.DisposeAsync();
            await listener.DropDatabaseObjectsAsync();
        }
    }

    // Poison handling and receive state of the receiver queue.
    private async Task<(int PoisonHandling, int ReceiveEnabled)> ReadReceiverQueueAsync(string naming, CancellationToken ct)
    {
        await using var sqlConnection = new SqlConnection(ConnectionString);
        await sqlConnection.OpenAsync(ct);

        await using var sqlCommand = sqlConnection.CreateCommand();
        sqlCommand.CommandText = "SELECT CONVERT(INT, is_poison_message_handling_enabled), CONVERT(INT, is_receive_enabled) FROM sys.service_queues WHERE schema_id = SCHEMA_ID(@schema) AND name = @queue;";
        sqlCommand.Parameters.AddWithValue("@schema", BrokerSchemaName);
        sqlCommand.Parameters.AddWithValue("@queue", $"{naming}_Receiver");
        await using var reader = await sqlCommand.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), "The receiver queue is missing.");
        return (reader.GetInt32(0), reader.GetInt32(1));
    }

    private async Task ExecuteAsync(string sql, CancellationToken ct)
    {
        await using var sqlConnection = new SqlConnection(ConnectionString);
        await sqlConnection.OpenAsync(ct);

        await using var sqlCommand = sqlConnection.CreateCommand();
        sqlCommand.CommandText = sql;
        await sqlCommand.ExecuteNonQueryAsync(ct);
    }
}