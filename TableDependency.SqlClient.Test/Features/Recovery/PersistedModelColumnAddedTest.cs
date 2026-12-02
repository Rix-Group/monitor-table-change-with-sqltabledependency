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

namespace TableDependency.SqlClient.Test.Features.Recovery;

public class PersistedModelColumnAddedTest(DatabaseFixture databaseFixture) : SqlTableDependencyBaseTest(databaseFixture)
{
    private const string TableName = nameof(PersistedModelColumnAddedTest);

    private sealed class OldModel
    {
        public string Name { get; set; } = string.Empty;
    }

    private sealed class NewModel
    {
        public string Name { get; set; } = string.Empty;
        public string Extra { get; set; } = string.Empty;
    }

    public override async ValueTask InitializeAsync()
        => await ExecuteAsync($"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}];"
            + $"CREATE TABLE [{TableName}] ([Id] INT IDENTITY(1, 1) NOT NULL PRIMARY KEY, [Name] NVARCHAR(100) NOT NULL, [Extra] NVARCHAR(100) NOT NULL DEFAULT (''));",
            TestContext.Current.CancellationToken);

    public override async ValueTask DisposeAsync()
        => await ExecuteAsync($"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}];", CancellationToken.None);

    [Fact]
    public async Task Restart_WithAnAddedColumn_RebuildsTheContractSoTheTableStaysWritable()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var persistentId = $"columnadded_{Guid.NewGuid():N}";

        var oldDependency = await SqlTableDependency<OldModel>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, persistentId: persistentId, ct: ct);
        oldDependency.OnChanged += _ => { };
        await oldDependency.StartAsync(ct: ct);
        await oldDependency.StopAsync();
        await oldDependency.DisposeAsync();

        var changes = new List<NewModel>();
        await using var newDependency = await SqlTableDependency<NewModel>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, persistentId: persistentId, ct: ct);
        newDependency.OnChanged += e => { lock (changes) changes.Add(e.Entity); };

        try
        {
            // ACT
            await newDependency.StartAsync(ct: ct);
            await ExecuteAsync($"INSERT INTO [{TableName}] (Name, Extra) VALUES ('name', 'extra');", ct);

            // ASSERT
            Assert.True(await PollUntilAsync(() => Task.FromResult(changes.Count > 0), TimeSpan.FromSeconds(30), ct));
            Assert.Equal("extra", changes[0].Extra);
        }
        finally
        {
            await newDependency.StopAsync();
            await newDependency.DropDatabaseObjectsAsync();
        }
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