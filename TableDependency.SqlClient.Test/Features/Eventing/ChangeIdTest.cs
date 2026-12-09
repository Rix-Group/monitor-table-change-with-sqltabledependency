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
using System.Collections.Concurrent;
using System.Text;
using System.Text.RegularExpressions;
using TableDependency.SqlClient.Base.Messages;

namespace TableDependency.SqlClient.Test.Features.Eventing;

public sealed class ChangeIdTest(DatabaseFixture databaseFixture) : SqlTableDependencyBaseTest(databaseFixture)
{
    private const string TableName = nameof(ChangeIdTest);

    private sealed class Model
    {
        public int Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    public override async ValueTask InitializeAsync() => await ExecuteAsync($"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}]; CREATE TABLE [{TableName}] ([Id] INT IDENTITY(1, 1) NOT NULL PRIMARY KEY, [Name] NVARCHAR(100) NOT NULL);", TestContext.Current.CancellationToken);

    public override async ValueTask DisposeAsync() => await ExecuteAsync($"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}];", CancellationToken.None);

    [Fact]
    public async Task OnChanged_EveryRowOfOneStatement_CarriesItsOwnChangeId()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var changes = new ConcurrentQueue<Guid?>();
        var allThree = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var listener = await SqlTableDependency<Model>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, ct: ct);
        listener.OnChanged += e =>
        {
            changes.Enqueue(e.ChangeId);
            if (changes.Count is 3)
                allThree.TrySetResult();
        };
        await listener.StartAsync(timeout: 60, watchdogTimeout: 120, ct: ct);

        // ACT
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name]) VALUES (N'a'), (N'b'), (N'c');", ct);
        await allThree.Task.WaitAsync(TimeSpan.FromSeconds(20), ct);

        // ASSERT
        Assert.All(changes, id => Assert.True(id is { } value && value != Guid.Empty, "A change arrived without an id."));
        Assert.Equal(3, changes.Distinct().Count());
    }

    // A persisted trigger deployed before 11.0.4 sends no id: its queued change still delivers, and the next start upgrades the trigger.
    [Fact]
    public async Task PersistedListener_TriggerFromBeforeChangeIds_DeliversQueuedChangeWithoutIdAndUpgrades()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var persistentId = $"changeid_{Guid.NewGuid():N}";
        string naming;
        await using (var deploy = await SqlTableDependency<Model>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, persistentId: persistentId, ct: ct))
        {
            deploy.OnChanged += _ => { };
            await deploy.StartAsync(timeout: 60, watchdogTimeout: 120, ct: ct);
            naming = deploy.NamingPrefix;
        }

        await DowngradeTriggerAsync(naming, ct);
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name]) VALUES (N'old');", ct);

        var changes = new ConcurrentDictionary<string, Guid?>();
        var both = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var listener = await SqlTableDependency<Model>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, persistentId: persistentId, ct: ct);
        listener.OnChanged += e =>
        {
            changes[e.Entity.Name] = e.ChangeId;
            if (changes.Count is 2)
                both.TrySetResult();
        };

        try
        {
            // ACT
            await listener.StartAsync(timeout: 60, watchdogTimeout: 120, ct: ct);
            await ExecuteAsync($"INSERT INTO [{TableName}] ([Name]) VALUES (N'new');", ct);
            await both.Task.WaitAsync(TimeSpan.FromSeconds(20), ct);
        }
        finally
        {
            await listener.DisposeAsync();
            await listener.DropDatabaseObjectsAsync();
        }

        // ASSERT
        Assert.Null(changes["old"]);
        Assert.NotNull(changes["new"]);
    }

    [Fact]
    public void AddMessage_EndMessageWithoutBody_LeavesChangeIdNull()
    {
        // ARRANGE
        var bag = new MessagesBag(Encoding.Unicode, ["p/StartMessage/Insert"], "p/EndMessage", ["p/Name"]);
        bag.AddMessage(new Message("p/StartMessage/Insert", null));

        // ACT
        bag.AddMessage(new Message("p/EndMessage", []));

        // ASSERT
        Assert.Null(bag.ChangeId);
    }

    [Theory]
    [InlineData(16, 0, false)]
    [InlineData(17, 0, false)]
    [InlineData(17, 1, true)]
    public void AddMessage_EndMessageFlagByte_SetsOldValuesUnpairedAndKeepsTheChangeId(int length, byte flag, bool unpaired)
    {
        // ARRANGE
        var id = Guid.NewGuid();
        var body = new byte[length];
        id.ToByteArray().CopyTo(body, 0);
        if (length > 16)
            body[16] = flag;
        var bag = new MessagesBag(Encoding.Unicode, ["p/StartMessage/Update"], "p/EndMessage", ["p/Name"]);
        bag.AddMessage(new Message("p/StartMessage/Update", null));

        // ACT
        bag.AddMessage(new Message("p/EndMessage", body));

        // ASSERT
        Assert.Equal(id, bag.ChangeId);
        Assert.Equal(unpaired, bag.OldValuesUnpaired);
    }

    // Rewrites the trigger the way 11.0.3 created it: the end message sent with an empty body.
    private async Task DowngradeTriggerAsync(string naming, CancellationToken ct)
    {
        await using var sqlConnection = new SqlConnection(ConnectionString);
        await sqlConnection.OpenAsync(ct);

        await using var sqlCommand = sqlConnection.CreateCommand();
        sqlCommand.CommandText = "SELECT OBJECT_DEFINITION(OBJECT_ID(@trigger));";
        sqlCommand.Parameters.AddWithValue("@trigger", $"[dbo].[tr_{naming}_Sender]");
        var definition = (string)(await sqlCommand.ExecuteScalarAsync(ct))!;
        Assert.Contains("NEWID()", definition);

        sqlCommand.Parameters.Clear();
        sqlCommand.CommandText = Regex.Replace(definition, @"^\s*CREATE\s+(OR\s+ALTER\s+)?TRIGGER", "CREATE OR ALTER TRIGGER", RegexOptions.IgnoreCase).Replace("(CONVERT(VARBINARY(16), NEWID()))", "(0x)");
        await sqlCommand.ExecuteNonQueryAsync(ct);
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