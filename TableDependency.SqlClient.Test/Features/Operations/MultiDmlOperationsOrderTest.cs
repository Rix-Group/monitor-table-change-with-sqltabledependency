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
using System.ComponentModel.DataAnnotations.Schema;
using TableDependency.SqlClient.Base.Enums;
using TableDependency.SqlClient.Base.EventArgs;

namespace TableDependency.SqlClient.Test.Features.Operations;

public class MultiDmlOperationsOrderTest(DatabaseFixture databaseFixture) : SqlTableDependencyBaseTest(databaseFixture)
{
    private class MultiDmlOperationsOrderTestModel
    {
        public int Id { get; set; }
        public DateTime When { get; set; }
        public string Letter { get; set; } = string.Empty;

        [NotMapped]
        public ChangeType ChangeType { get; set; }
    }

    private static readonly string TableName = typeof(MultiDmlOperationsOrderTestModel).Name;
    private readonly List<MultiDmlOperationsOrderTestModel> _checkValues = [];

    public override async ValueTask InitializeAsync()
    {
        await using var sqlConnection = new SqlConnection(ConnectionString);
        await sqlConnection.OpenAsync(TestContext.Current.CancellationToken);

        await using var sqlCommand = sqlConnection.CreateCommand();
        sqlCommand.CommandText = $"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}];";
        await sqlCommand.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);

        sqlCommand.CommandText = $"CREATE TABLE [{TableName}]([Id] [int] NULL, [Letter] NVARCHAR(50), [When] DATETIME NOT NULL)";
        await sqlCommand.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    public override async ValueTask DisposeAsync()
    {
        await using var sqlConnection = new SqlConnection(ConnectionString);
        await sqlConnection.OpenAsync(CancellationToken.None);

        await using var sqlCommand = sqlConnection.CreateCommand();
        sqlCommand.CommandText = $"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}];";
        await sqlCommand.ExecuteNonQueryAsync(CancellationToken.None);
    }

    [Fact]
    public async Task MultiInsertTest1()
    {
        SqlTableDependency<MultiDmlOperationsOrderTestModel>? tableDependency = null;

        try
        {
            // ARRANGE
            tableDependency = await SqlTableDependency<MultiDmlOperationsOrderTestModel>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, ct: TestContext.Current.CancellationToken);
            tableDependency.OnChanged += TableDependency_Changed;
            tableDependency.OnException += TableDependency_OnException;
            await tableDependency.StartAsync(ct: TestContext.Current.CancellationToken);

            // ACT
            await MultiInsertOperation1();
            await PollUntilAsync(() => Task.FromResult(_checkValues.Count >= 3), TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        }
        finally
        {
            if (tableDependency is not null)
                await tableDependency.DisposeAsync();
        }

        // ASSERT
        Assert.Equal(3, _checkValues.Count);
        Assert.Equal(100, _checkValues[0].Id);
        Assert.Equal(200, _checkValues[1].Id);
        Assert.Equal(300, _checkValues[2].Id);
    }

    [Fact]
    public async Task MultiInsertTest2()
    {
        SqlTableDependency<MultiDmlOperationsOrderTestModel>? tableDependency = null;

        try
        {
            // ARRANGE
            tableDependency = await SqlTableDependency<MultiDmlOperationsOrderTestModel>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, ct: TestContext.Current.CancellationToken);
            tableDependency.OnChanged += TableDependency_Changed;
            tableDependency.OnException += TableDependency_OnException;
            await tableDependency.StartAsync(ct: TestContext.Current.CancellationToken);

            // ACT
            await MultiInsertOperation2();
            await PollUntilAsync(() => Task.FromResult(_checkValues.Count >= 3), TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        }
        finally
        {
            if (tableDependency is not null)
                await tableDependency.DisposeAsync();
        }

        // ASSERT
        Assert.Equal(3, _checkValues.Count);
        Assert.Equal("a", _checkValues[0].Letter);
        Assert.Equal("b", _checkValues[1].Letter);
        Assert.Equal("c", _checkValues[2].Letter);
    }

    private static void TableDependency_OnException(ExceptionEventArgs e)
        => Assert.Fail(e.Exception?.Message);

    private void TableDependency_Changed(RecordChangedEventArgs<MultiDmlOperationsOrderTestModel> e)
    {
        switch (e.ChangeType)
        {
            case ChangeType.Insert:
                _checkValues.Add(new() { Id = e.Entity.Id, When = e.Entity.When, Letter = e.Entity.Letter });
                break;

            case ChangeType.Update:
                throw new Exception("Update non expected");

            case ChangeType.Delete:
                throw new Exception("Delete non expected");
        }
    }

    private async Task MultiInsertOperation1()
    {
        await using var sqlConnection = new SqlConnection(ConnectionString);
        await sqlConnection.OpenAsync(TestContext.Current.CancellationToken);

        await using var sqlCommand = sqlConnection.CreateCommand();
        sqlCommand.CommandText = $"INSERT INTO [{TableName}] ([Id], [When]) VALUES"
            + "(100, GETDATE()),"
            + "(200, GETDATE()),"
            + "(300, GETDATE())";
        await sqlCommand.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private async Task MultiInsertOperation2()
    {
        await using var sqlConnection = new SqlConnection(ConnectionString);
        await sqlConnection.OpenAsync(TestContext.Current.CancellationToken);

        await using var sqlCommand = sqlConnection.CreateCommand();
        sqlCommand.CommandText = $"INSERT INTO [{TableName}] ([When], [Letter]) VALUES"
            + "(GETDATE(), 'a'),"
            + "(GETDATE(), 'b'),"
            + "(GETDATE(), 'c')";
        await sqlCommand.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }
}