using Microsoft.Data.SqlClient;
using System.Collections.Concurrent;
using TableDependency.SqlClient.Base.Enums;

namespace TableDependency.SqlClient.Test.Features.Trigger;

public sealed class MultiRowUpdateOldValuesTest(DatabaseFixture databaseFixture) : SqlTableDependencyBaseTest(databaseFixture)
{
    private const string TableName = nameof(MultiRowUpdateOldValuesTest);
    private const int Rows = 200;

    private sealed class Model
    {
        public int Id { get; set; }
        public int Code { get; set; }
        public int Version { get; set; }
    }

    private sealed class NullableOnlyModel
    {
        public string? Note { get; set; }
    }

    public override async ValueTask InitializeAsync()
        => await ExecuteAsync(
            $"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}]; "
            + $"CREATE TABLE [{TableName}] ([Id] INT NOT NULL PRIMARY KEY CLUSTERED, [Code] INT NOT NULL, [Version] INT NOT NULL, [Note] NVARCHAR(50) NULL, [Pad] CHAR(500) NOT NULL DEFAULT ''); "
            + $"CREATE UNIQUE NONCLUSTERED INDEX [IX_{TableName}_Code] ON [{TableName}] ([Code]); "
            + $"INSERT INTO [{TableName}] ([Id], [Code], [Version]) SELECT n, ({Rows} + 1 - n), n FROM (SELECT TOP ({Rows}) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n FROM sys.all_objects) x;",
            TestContext.Current.CancellationToken);

    public override async ValueTask DisposeAsync() => await ExecuteAsync($"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}];", CancellationToken.None);

    // Each shape changes a unique-index key, so the plan can split, sort and collapse rows out of key order.
    [Theory]
    [InlineData(false, "UPDATE [{0}] SET [Code] = [Code] % {1} + 1, [Version] = [Version] + 1000")]
    [InlineData(false, "UPDATE t SET [Code] = -[Code], [Version] = [Version] + 1000 FROM [{0}] t WITH (INDEX([IX_{0}_Code]))")]
    [InlineData(true, "UPDATE [{0}] SET [Code] = [Code] % {1} + 1, [Version] = [Version] + 1000")]
    public async Task MultiRowUpdate_EachNotificationCarriesItsOwnRowsOldValues(bool notifyOnUnmappedChanges, string updateSql)
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        ConcurrentBag<(int NewId, int NewVersion, int? OldId, int? OldVersion)> updates = [];
        await using var listener = await SqlTableDependency<Model>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, includeOldEntity: true, ct: ct);
        listener.NotifyOnUnmappedChanges = notifyOnUnmappedChanges;
        listener.OnChanged += e =>
        {
            if (e.ChangeType is ChangeType.Update)
                updates.Add((e.Entity.Id, e.Entity.Version, e.OldEntity?.Id, e.OldEntity?.Version));
        };
        await listener.StartAsync(timeout: 60, watchdogTimeout: 120, ct: ct);

        // ACT
        await ExecuteAsync(string.Format(updateSql, TableName, Rows), ct);
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (updates.Count < Rows && DateTime.UtcNow < deadline)
            await Task.Delay(100, ct);

        // ASSERT
        Assert.Equal(Rows, updates.Count);
        Assert.All(updates, u =>
        {
            Assert.Equal(u.NewId, u.OldId);
            Assert.Equal(u.NewVersion - 1000, u.OldVersion);
        });
    }

    [Fact]
    public async Task MultiRowUpdate_ThatReordersTheKey_NeverReportsAnotherRowsOldValues()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        ConcurrentBag<(int NewVersion, int? OldVersion)> updates = [];
        await using var listener = await SqlTableDependency<Model>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, includeOldEntity: true, ct: ct);
        listener.OnChanged += e =>
        {
            if (e.ChangeType is ChangeType.Update)
                updates.Add((e.Entity.Version, e.OldEntity?.Version));
        };
        await listener.StartAsync(timeout: 60, watchdogTimeout: 120, ct: ct);

        // ACT
        await ExecuteAsync($"UPDATE [{TableName}] SET [Id] = {Rows} + 1 - [Id], [Version] = [Version] + 1000", ct);
        await WaitForAsync(updates, ct);

        // ASSERT
        Assert.Equal(Rows, updates.Count);
        Assert.All(updates, u => Assert.True(u.OldVersion is null || u.OldVersion == u.NewVersion - 1000, $"New version {u.NewVersion} reported old version {u.OldVersion}."));
    }

    [Fact]
    public async Task SingleRowUpdate_ThatChangesTheKey_KeepsItsOldValues()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        ConcurrentBag<(int NewId, int? OldId, int? OldVersion)> updates = [];
        await using var listener = await SqlTableDependency<Model>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, includeOldEntity: true, ct: ct);
        listener.OnChanged += e =>
        {
            if (e.ChangeType is ChangeType.Update)
                updates.Add((e.Entity.Id, e.OldEntity?.Id, e.OldEntity?.Version));
        };
        await listener.StartAsync(timeout: 60, watchdogTimeout: 120, ct: ct);

        // ACT
        await ExecuteAsync($"UPDATE [{TableName}] SET [Id] = 5000 WHERE [Id] = 7", ct);
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (updates.IsEmpty && DateTime.UtcNow < deadline)
            await Task.Delay(100, ct);

        // ASSERT
        var update = Assert.Single(updates);
        Assert.Equal((5000, 7, 7), update);
    }

    [Fact]
    public async Task SingleRowUpdate_FromAllNullOldValues_StillReportsTheOldEntity()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        ConcurrentBag<(string? New, bool HasOld, string? Old)> updates = [];
        await using var listener = await SqlTableDependency<NullableOnlyModel>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, includeOldEntity: true, ct: ct);
        listener.OnChanged += e =>
        {
            if (e.ChangeType is ChangeType.Update)
                updates.Add((e.Entity.Note, e.OldEntity is not null, e.OldEntity?.Note));
        };
        await listener.StartAsync(timeout: 60, watchdogTimeout: 120, ct: ct);

        // ACT
        await ExecuteAsync($"UPDATE [{TableName}] SET [Note] = N'set' WHERE [Id] = 7", ct);
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (updates.IsEmpty && DateTime.UtcNow < deadline)
            await Task.Delay(100, ct);

        // ASSERT
        var update = Assert.Single(updates);
        Assert.Equal(("set", true, (string?)null), update);
    }

    private static async Task WaitForAsync<TItem>(ConcurrentBag<TItem> updates, CancellationToken ct)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (updates.Count < Rows && DateTime.UtcNow < deadline)
            await Task.Delay(100, ct);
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