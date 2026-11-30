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
using System.Diagnostics;
using System.Dynamic;
using TableDependency.SqlClient.Base.Enums;

namespace TableDependency.SqlClient.Test.Features.Lifecycle;

// Disposing right after a delivered notification races the loop's next WAITFOR; the stop must not sit out the receive timeout.
public sealed class StopAfterNotificationTest(DatabaseFixture databaseFixture) : SqlTableDependencyBaseTest(databaseFixture)
{
    private const string TableName = nameof(StopAfterNotificationTest);
    private const int Iterations = 20;
    private static readonly TimeSpan StopDeadline = TimeSpan.FromSeconds(10);

    public override async ValueTask InitializeAsync()
    {
        await using var sqlConnection = new SqlConnection(ConnectionString);
        await sqlConnection.OpenAsync(TestContext.Current.CancellationToken);

        await using var sqlCommand = sqlConnection.CreateCommand();
        sqlCommand.CommandText = $"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}];";
        await sqlCommand.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);

        sqlCommand.CommandText = $"CREATE TABLE [{TableName}] ([Id] INT IDENTITY(1, 1) NOT NULL PRIMARY KEY, [Name] NVARCHAR(100) NOT NULL);";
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
    public async Task DisposeAsync_RightAfterCallback_StopsWithoutWaitingForReceiveTimeout()
    {
        var ct = TestContext.Current.CancellationToken;

        for (var iteration = 1; iteration <= Iterations; iteration++)
        {
            // ARRANGE
            var tableDependency = await SqlTableDependency<ExpandoObject>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, ct: ct);
            var naming = tableDependency.NamingPrefix;
            var delivered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var callbacksAfterDispose = 0;
            var disposed = false;
            tableDependency.OnChanged += _ =>
            {
                if (Volatile.Read(ref disposed))
                    Interlocked.Increment(ref callbacksAfterDispose);
                delivered.TrySetResult();
            };

            Task disposeTask;
            var stopwatch = new Stopwatch();
            try
            {
                await tableDependency.StartAsync(ct: ct);
                await InsertAsync($"row {iteration}", ct);
                await delivered.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);
            }
            finally
            {
                // ACT
                stopwatch.Start();
                disposeTask = tableDependency.DisposeAsync().AsTask();
            }

            var stoppedInTime = await Task.WhenAny(disposeTask, Task.Delay(StopDeadline, ct)) == disposeTask;
            // A late stop is still awaited so the failing run leaves no listener or objects behind.
            await disposeTask.WaitAsync(TimeSpan.FromMinutes(5), ct);
            stopwatch.Stop();
            Volatile.Write(ref disposed, true);

            // ASSERT
            Assert.True(stoppedInTime, $"Iteration {iteration}: DisposeAsync took {stopwatch.Elapsed.TotalSeconds:F1}s after the callback completed (deadline {StopDeadline.TotalSeconds}s).");
            Assert.Equal(TableDependencyStatus.StopDueToCancellation, tableDependency.Status);
            Assert.Equal(0, callbacksAfterDispose);
            Assert.True(await AreAllDbObjectDisposedAsync(naming, ct), $"Iteration {iteration}: non-persisted objects survived disposal.");
        }
    }

    private async Task InsertAsync(string name, CancellationToken ct)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await using var sqlConnection = new SqlConnection(ConnectionString);
                await sqlConnection.OpenAsync(ct);

                await using var sqlCommand = sqlConnection.CreateCommand();
                sqlCommand.CommandText = $"INSERT INTO [{TableName}] ([Name]) VALUES (@name);";
                sqlCommand.Parameters.AddWithValue("@name", name);
                await sqlCommand.ExecuteNonQueryAsync(ct);
                return;
            }
            catch (SqlException ex) when (ex.Number is 1205 && attempt < 5)
            {
                // Trigger SEND can be a deadlock victim against the listener's RECEIVE; retry.
                await Task.Delay(TimeSpan.FromMilliseconds(100 * attempt), ct);
            }
        }
    }
}