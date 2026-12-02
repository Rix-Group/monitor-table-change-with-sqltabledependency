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

global using Xunit;
global using TableDependency.SqlClient.Test.Base;
global using TableDependency.SqlClient.Test.Fixtures;
using Microsoft.Data.SqlClient;

namespace TableDependency.SqlClient.Test.Base;

public abstract class SqlTableDependencyBaseTest(DatabaseFixture databaseFixture) : IAsyncLifetime
{
    private readonly DatabaseFixture _databaseFixture = databaseFixture;

    // Admin connection for test scaffolding.
    protected string ConnectionString => _databaseFixture.MsSqlContainerConnectionString;

    // Non-admin baseline connection handed to SqlTableDependency under test (every grant plus db-wide CONTROL).
    protected string DependencyConnectionString => _databaseFixture.BaselineConnectionString;

    protected static string BrokerSchemaName => SqlTableDependency<object>.DefaultBrokerSchemaName;

    protected async Task<bool> AreAllDbObjectDisposedAsync(string naming, CancellationToken ct = default)
    {
        await using var sqlConnection = new SqlConnection(ConnectionString);
        await sqlConnection.OpenAsync(ct);

        await using var sqlCommand = sqlConnection.CreateCommand();
        sqlCommand.CommandText = $"SELECT COUNT(*) FROM sys.objects WITH (NOLOCK) WHERE name = N'tr_{naming}_Sender'";
        var triggerExists = Convert.ToInt32(await sqlCommand.ExecuteScalarAsync(ct));

        sqlCommand.CommandText = $"SELECT COUNT(*) FROM sys.service_contracts WITH (NOLOCK) WHERE (name = N'{naming}' OR (LEN(name) = LEN(N'{naming}') + 10 AND LEFT(name, LEN(N'{naming}_v')) = N'{naming}_v'))";
        var contractExists = Convert.ToInt32(await sqlCommand.ExecuteScalarAsync(ct));

        sqlCommand.CommandText = $"SELECT COUNT(*) FROM sys.service_message_types WITH (NOLOCK) WHERE name = N'{naming}_Updated'";
        var messageExists = Convert.ToInt32(await sqlCommand.ExecuteScalarAsync(ct));

        sqlCommand.CommandText = $"SELECT COUNT(*) FROM sys.service_queues WHERE name = N'{naming}_Receiver'";
        var receiverQueueExists = Convert.ToInt32(await sqlCommand.ExecuteScalarAsync(ct));

        sqlCommand.CommandText = $"SELECT COUNT(*) FROM sys.service_queues WHERE name = N'{naming}_Sender'";
        var senderQueueExists = Convert.ToInt32(await sqlCommand.ExecuteScalarAsync(ct));

        sqlCommand.CommandText = $"SELECT COUNT(*) FROM sys.services WHERE name = N'{naming}_Receiver'";
        var serviceExists = Convert.ToInt32(await sqlCommand.ExecuteScalarAsync(ct));

        sqlCommand.CommandText = $"SELECT COUNT(*) FROM sys.objects WITH (NOLOCK) WHERE name = N'{naming}_QueueActivationSender'";
        var procedureExists = Convert.ToInt32(await sqlCommand.ExecuteScalarAsync(ct));

        return serviceExists is 0 && senderQueueExists is 0 && receiverQueueExists is 0 && triggerExists is 0 && messageExists is 0 && procedureExists is 0 && contractExists is 0;
    }

    // Polls an async condition until it returns true or the timeout elapses.
    protected static async Task<bool> PollUntilAsync(Func<Task<bool>> condition, TimeSpan timeout, CancellationToken ct = default)
    {
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeoutCts.CancelAfter(timeout);

        while (true)
        {
            if (await condition())
                return true;

            try
            {
                await Task.Delay(TimeSpan.FromMilliseconds(200), timeoutCts.Token);
            }
            catch (OperationCanceledException) when (timeoutCts.IsCancellationRequested && !ct.IsCancellationRequested)
            {
                return false;
            }
        }
    }

    // Lists any leftover db objects (with owning schema) for a naming prefix; empty when fully cleaned up.
    protected async Task<IReadOnlyList<string>> GetSurvivingDbObjectsAsync(string naming, CancellationToken ct = default)
    {
        await using var sqlConnection = new SqlConnection(ConnectionString);
        await sqlConnection.OpenAsync(ct);

        await using var sqlCommand = sqlConnection.CreateCommand();
        sqlCommand.CommandText = $@"
SELECT 'trigger ' + QUOTENAME(SCHEMA_NAME(schema_id)) + '.' + QUOTENAME(name) FROM sys.objects WITH (NOLOCK) WHERE name = N'tr_{naming}_Sender'
UNION ALL SELECT 'procedure ' + QUOTENAME(SCHEMA_NAME(schema_id)) + '.' + QUOTENAME(name) FROM sys.objects WITH (NOLOCK) WHERE name = N'{naming}_QueueActivationSender'
UNION ALL SELECT 'queue ' + QUOTENAME(SCHEMA_NAME(schema_id)) + '.' + QUOTENAME(name) FROM sys.service_queues WITH (NOLOCK) WHERE name IN (N'{naming}_Receiver', N'{naming}_Sender')
UNION ALL SELECT 'service ' + QUOTENAME(name) FROM sys.services WITH (NOLOCK) WHERE name IN (N'{naming}_Receiver', N'{naming}_Sender')
UNION ALL SELECT 'contract ' + QUOTENAME(name) FROM sys.service_contracts WITH (NOLOCK) WHERE (name = N'{naming}' OR (LEN(name) = LEN(N'{naming}') + 10 AND LEFT(name, LEN(N'{naming}_v')) = N'{naming}_v'))
UNION ALL SELECT 'message_type ' + QUOTENAME(name) FROM sys.service_message_types WITH (NOLOCK) WHERE name = N'{naming}_Updated';";

        var survivors = new List<string>();
        await using var reader = await sqlCommand.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
            survivors.Add(reader.GetString(0));

        return survivors;
    }

    protected async Task<int> CountConversationEndpointsAsync(string? naming = null, CancellationToken ct = default)
    {
        await using var sqlConnection = new SqlConnection(ConnectionString);
        await sqlConnection.OpenAsync(ct);

        await using var sqlCommand = sqlConnection.CreateCommand();
        sqlCommand.CommandText = "select COUNT(*) from sys.conversation_endpoints WITH (NOLOCK)" + (string.IsNullOrWhiteSpace(naming) ? ";" : $" WHERE [far_service] = '{naming}_Receiver';");
        return (int)await sqlCommand.ExecuteScalarAsync(ct);
    }

    protected static byte[] GetBytes(string str, int? length = null)
    {
        if (str is null)
            return null!;

        byte[] bytes = length.HasValue
            ? new byte[length.Value]
            : new byte[str.Length * sizeof(char)];

        Buffer.BlockCopy(str.ToCharArray(), 0, bytes, 0, str.Length * sizeof(char));
        return bytes;
    }

    protected static string GetString(byte[] bytes)
    {
        if (bytes is null)
            return null!;

        char[] chars = new char[bytes.Length / sizeof(char)];
        Buffer.BlockCopy(bytes, 0, chars, 0, bytes.Length);

        return new string(chars);
    }

    public virtual ValueTask InitializeAsync()
        => ValueTask.CompletedTask;

    public virtual ValueTask DisposeAsync()
    {
        GC.SuppressFinalize(this);
        return ValueTask.CompletedTask;
    }
}