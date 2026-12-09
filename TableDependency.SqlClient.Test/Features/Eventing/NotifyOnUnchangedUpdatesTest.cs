using Microsoft.Data.SqlClient;
using TableDependency.SqlClient.Base.Enums;
using TableDependency.SqlClient.Base.EventArgs;
using TableDependency.SqlClient.Base.Interfaces;

namespace TableDependency.SqlClient.Test.Features.Eventing;

public class NotifyOnUnchangedUpdatesTest(DatabaseFixture databaseFixture) : SqlTableDependencyBaseTest(databaseFixture)
{
    private const string TableName = nameof(NotifyOnUnchangedUpdatesTest);

    public sealed class KeyModel
    {
        public int Id { get; set; }
    }

    public sealed class CodeModel
    {
        public int Id { get; set; }
        public string Code { get; set; } = string.Empty;
    }

    private sealed class KeyModelBuilder : SqlTableDependencyBuilder<KeyModel>
    {
        public KeyModelBuilder(string connectionString) : base(connectionString)
        {
            TableName = NotifyOnUnchangedUpdatesTest.TableName;
            NotifyOnUnchangedUpdates = true;
        }
    }

    public override async ValueTask InitializeAsync()
        => await ExecuteAsync($"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}]; CREATE TABLE [{TableName}]([Id] [int] IDENTITY(1, 1) NOT NULL PRIMARY KEY, [Name] [NVARCHAR](50) NULL, [Code] [NVARCHAR](50) NULL);", TestContext.Current.CancellationToken);

    public override async ValueTask DisposeAsync()
        => await ExecuteAsync($"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}];", CancellationToken.None);

    [Theory]
    [InlineData(false, 0)]
    [InlineData(true, 1)]
    public async Task KeyOnlyModel_UpdateOfUnmappedColumn_NotifiedOnlyWhenEnabled(bool notifyOnUnchangedUpdates, int expectedUpdates)
    {
        // ARRANGE
        await using var listener = await SqlTableDependency<KeyModel>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, ct: TestContext.Current.CancellationToken);
        listener.NotifyOnUnchangedUpdates = notifyOnUnchangedUpdates;

        // ACT
        var changes = await CaptureAsync(listener, $"INSERT INTO [{TableName}] ([Name]) VALUES ('a'); UPDATE [{TableName}] SET [Name] = 'b'; DELETE FROM [{TableName}];", 1);

        // ASSERT
        Assert.Equal(expectedUpdates, changes.Count(c => c.ChangeType is ChangeType.Update));
        Assert.All(changes, c => Assert.Equal(1, c.Entity.Id));
    }

    [Fact]
    public async Task Enabled_WithOldEntity_UpdateCarriesTheOldValues()
    {
        // ARRANGE
        await using var listener = await SqlTableDependency<CodeModel>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, includeOldEntity: true, ct: TestContext.Current.CancellationToken);
        listener.NotifyOnUnchangedUpdates = true;

        // ACT
        var changes = await CaptureAsync(listener, $"INSERT INTO [{TableName}] ([Name], [Code]) VALUES ('a', 'X'); UPDATE [{TableName}] SET [Name] = 'b'; DELETE FROM [{TableName}];", 1);

        // ASSERT
        var update = Assert.Single(changes, c => c.ChangeType is ChangeType.Update);
        Assert.Equal("X", update.Entity.Code);
        Assert.NotNull(update.OldEntity);
        Assert.Equal(1, update.OldEntity.Id);
        Assert.Equal("X", update.OldEntity.Code);
    }

    [Fact]
    public async Task Enabled_WithUpdateOf_StillIgnoresUpdatesThatDoNotTouchTheUpdateOfColumns()
    {
        // ARRANGE
        var updateOf = new UpdateOfModel<CodeModel>();
        updateOf.Add(m => m.Code);
        await using var listener = await SqlTableDependency<CodeModel>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, updateOf: updateOf, ct: TestContext.Current.CancellationToken);
        listener.NotifyOnUnchangedUpdates = true;

        // ACT
        var changes = await CaptureAsync(listener, $"INSERT INTO [{TableName}] ([Name], [Code]) VALUES ('a', 'X'); UPDATE [{TableName}] SET [Name] = 'b'; UPDATE [{TableName}] SET [Code] = [Code]; DELETE FROM [{TableName}];", 1);

        // ASSERT
        Assert.Single(changes, c => c.ChangeType is ChangeType.Update);
    }

    [Fact]
    public async Task Enabled_MultiRowUpdate_NotifiesEveryRow()
    {
        // ARRANGE
        await using var listener = await SqlTableDependency<KeyModel>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, ct: TestContext.Current.CancellationToken);
        listener.NotifyOnUnchangedUpdates = true;

        // ACT
        var changes = await CaptureAsync(listener, $"INSERT INTO [{TableName}] ([Name]) VALUES ('a'), ('b'), ('c'); UPDATE [{TableName}] SET [Name] = 'z'; DELETE FROM [{TableName}];", 3);

        // ASSERT
        Assert.Equal([1, 2, 3], changes.Where(c => c.ChangeType is ChangeType.Update).Select(c => c.Entity.Id).Order());
    }

    [Fact]
    public async Task PersistedListener_EnabledOnRestart_AltersTheDeployedTrigger()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var persistentId = $"unchanged_{Guid.NewGuid():N}";
        List<RecordChangedEventArgs<KeyModel>> before;
        List<RecordChangedEventArgs<KeyModel>> after;

        // ACT
        await using (var first = await SqlTableDependency<KeyModel>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, persistentId: persistentId, ct: ct))
            before = await CaptureAsync(first, $"INSERT INTO [{TableName}] ([Name]) VALUES ('a'); UPDATE [{TableName}] SET [Name] = 'b'; DELETE FROM [{TableName}];", 1);

        var second = await SqlTableDependency<KeyModel>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, persistentId: persistentId, ct: ct);
        try
        {
            second.NotifyOnUnchangedUpdates = true;
            after = await CaptureAsync(second, $"INSERT INTO [{TableName}] ([Name]) VALUES ('a'); UPDATE [{TableName}] SET [Name] = 'b'; DELETE FROM [{TableName}];", 1);
        }
        finally
        {
            await second.DisposeAsync();
            await second.DropDatabaseObjectsAsync();
        }

        // ASSERT
        Assert.DoesNotContain(before, c => c.ChangeType is ChangeType.Update);
        Assert.Single(after, c => c.ChangeType is ChangeType.Update);
    }

    [Fact]
    public async Task Builder_PassesTheSettingToTheListener()
    {
        // ARRANGE
        ITableDependencyBuilder<KeyModel> builder = new KeyModelBuilder(DependencyConnectionString);

        // ACT
        await using var listener = await builder.BuildAsync(ct: TestContext.Current.CancellationToken);

        // ASSERT
        Assert.True(((SqlTableDependency<KeyModel>)listener).NotifyOnUnchangedUpdates);
    }

    // Starts the listener, runs the SQL and returns every change once all expected deletes (sent last) have arrived.
    private async Task<List<RecordChangedEventArgs<TModel>>> CaptureAsync<TModel>(SqlTableDependency<TModel> listener, string sql, int expectedDeletes) where TModel : class, new()
    {
        var ct = TestContext.Current.CancellationToken;
        List<RecordChangedEventArgs<TModel>> changes = [];
        listener.OnChanged += e => { lock (changes) changes.Add(e); };
        await listener.StartAsync(ct: ct);

        await ExecuteAsync(sql, ct);
        Assert.True(await PollUntilAsync(() => Task.FromResult(changes.Count(c => c.ChangeType is ChangeType.Delete) >= expectedDeletes), TimeSpan.FromSeconds(30), ct), "The deletes never arrived.");

        await listener.StopAsync();
        lock (changes)
            return [.. changes];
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