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
using Microsoft.Extensions.Logging;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Reflection;

namespace TableDependency.SqlClient.Test.Features.Recovery;

// A persisted listener promises catch-up across a stop: a change its autocommit RECEIVE took off the queue but never dispatched must not vanish.
// Each reproduces a window that lost the change on 11.0.3; it must now be delivered exactly once, by the first listener or after the restart.
public sealed class PersistedReceiveLossOnStopTest(DatabaseFixture databaseFixture) : SqlTableDependencyBaseTest(databaseFixture)
{
    private const string TableName = nameof(PersistedReceiveLossOnStopTest);
    private static readonly TimeSpan DeliveryDeadline = TimeSpan.FromSeconds(20);

    private sealed class Model
    {
        public int Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    public override async ValueTask InitializeAsync() => await ExecuteAsync($"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}]; CREATE TABLE [{TableName}] ([Id] INT IDENTITY(1, 1) NOT NULL PRIMARY KEY, [Name] NVARCHAR(100) NOT NULL);", TestContext.Current.CancellationToken);

    public override async ValueTask DisposeAsync() => await ExecuteAsync($"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}];", CancellationToken.None);

    // Stop lands after the server's RECEIVE committed but before the loop read the rows: no lost cancel and no connection close involved.
    [Fact]
    public async Task PersistedListener_StopAfterReceiveCommittedBeforeRead_RedeliversTheChange()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var persistentId = $"recvloss_read_{Guid.NewGuid():N}";
        using var stopCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var armed = 0;

        // The loop logs "Starting to read." once the receive returned with its rows and before ReadAsync; stopping there is the window.
        var logger = new HookLogger(message =>
        {
            if (message == "Starting to read." && Interlocked.CompareExchange(ref armed, 0, 1) == 1)
                stopCts.Cancel();
        });

        var first = await SqlTableDependency<Model>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, logger: logger, persistentId: persistentId, ct: ct);
        var naming = first.NamingPrefix;
        var firstDelivered = 0;
        first.OnChanged += _ => Interlocked.Increment(ref firstDelivered);
        try
        {
            await first.StartAsync(timeout: 60, watchdogTimeout: 120, ct: stopCts.Token);
            await WaitForReceiveAsync(naming, ct);

            // ACT
            Volatile.Write(ref armed, 1);
            await InsertAsync("lost-before-read", ct);
            await first.StopAsync().WaitAsync(TimeSpan.FromSeconds(30), ct);
        }
        finally
        {
            await first.DisposeAsync();
        }

        var evidence = await DescribeBrokerStateAsync(naming, ct);
        var delivered = await RestartAndCollectAsync(persistentId, expected: 1 - firstDelivered, ct);

        // ASSERT
        Assert.True(firstDelivered + delivered.Count == 1, $"Expected exactly one delivery: first listener {firstDelivered}, after restart [{string.Join(", ", delivered)}]. After stop: {evidence}");
    }

    // Lost cancel, and a change lands inside ReceiveCancelGrace: the server completes and commits the RECEIVE, and the loop closes the reader unread.
    [Fact]
    public async Task PersistedListener_LostCancelChangeDuringGrace_RedeliversTheChange()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var persistentId = $"recvloss_grace_{Guid.NewGuid():N}";
        var first = await SqlTableDependency<Model>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, persistentId: persistentId, ct: ct);
        var naming = first.NamingPrefix;
        var firstDelivered = 0;
        first.OnChanged += _ => Interlocked.Increment(ref firstDelivered);

        // Latches the WAITFOR command's cancel the way SqlClient 8.0 does when the cancel races the request write.
        using var lostCancel = new LostCancelInjector($"[{naming}_Receiver]");
        try
        {
            await first.StartAsync(timeout: 60, watchdogTimeout: 120, ct: ct);
            await WaitForReceiveAsync(naming, ct);
            Assert.True(lostCancel.LoseCancel(), "The receive command was not intercepted, so the cancel was not lost.");

            // ACT
            var stop = first.StopAsync();
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            await InsertAsync("during-grace", ct);
            await stop.WaitAsync(TimeSpan.FromSeconds(30), ct);
        }
        finally
        {
            await first.DisposeAsync();
        }

        var evidence = await DescribeBrokerStateAsync(naming, ct);
        var delivered = await RestartAndCollectAsync(persistentId, expected: 1 - firstDelivered, ct);

        // ASSERT
        Assert.True(firstDelivered + delivered.Count == 1, $"Expected exactly one delivery: first listener {firstDelivered}, after restart [{string.Join(", ", delivered)}]. After stop: {evidence}");
    }

    // The 11.0.3 close path: the attention is lost, the client closes after ReceiveCancelGrace, and the server notices the disconnect late
    // (load, or anything between client and server), so its session is still in WAITFOR when the next change is inserted.
    [Fact]
    public async Task PersistedListener_LostCancelThenCloseNoticedLate_RedeliversChangesInsertedWhileStopped()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var persistentId = $"recvloss_close_{Guid.NewGuid():N}";

        // The listener connects through a proxy that keeps the server side open for a while after the client closes.
        await using var proxy = new LateCloseProxy(ConnectionString, TimeSpan.FromSeconds(5));
        var first = await SqlTableDependency<Model>.CreateSqlTableDependencyAsync(proxy.Reroute(DependencyConnectionString), tableName: TableName, persistentId: persistentId, ct: ct);
        var naming = first.NamingPrefix;
        first.OnChanged += _ => { };

        using var lostCancel = new LostCancelInjector($"[{naming}_Receiver]");
        var stopwatch = new Stopwatch();
        string sessionsAfterStop;
        try
        {
            await first.StartAsync(timeout: 60, watchdogTimeout: 120, ct: ct);
            await WaitForReceiveAsync(naming, ct);
            Assert.True(lostCancel.LoseCancel(), "The receive command was not intercepted, so the cancel was not lost.");

            // ACT
            stopwatch.Start();
            await first.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(30), ct);
            stopwatch.Stop();
            sessionsAfterStop = await DescribeReceiveSessionsAsync(naming, ct);
            await InsertAsync("after-stop-1", ct);
            await InsertAsync("after-stop-2", ct);
            await InsertAsync("after-stop-3", ct);
        }
        finally
        {
            await first.DisposeAsync();
        }

        await proxy.DisposeAsync();
        var evidence = await DescribeBrokerStateAsync(naming, ct);
        var delivered = await RestartAndCollectAsync(persistentId, expected: 3, ct);

        // ASSERT
        Assert.True(stopwatch.Elapsed >= TimeSpan.FromSeconds(1.5), $"Stop took {stopwatch.Elapsed.TotalSeconds:F1}s: the attention was not lost, so the close path did not run.");
        Assert.True(delivered.Count == 3, $"Delivered after restart: [{string.Join(", ", delivered)}]. Receive sessions right after stop: {sessionsAfterStop}. After inserts: {evidence}");
    }

    // Restarts with the same persistent id and collects names until the expected count arrives or the deadline passes; with none expected it
    // still listens briefly, so a duplicate redelivery is caught.
    private async Task<List<string>> RestartAndCollectAsync(string persistentId, int expected, CancellationToken ct)
    {
        var delivered = new ConcurrentQueue<string>();
        var all = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var second = await SqlTableDependency<Model>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, persistentId: persistentId, ct: ct);
        second.OnChanged += e =>
        {
            delivered.Enqueue(e.Entity.Name);
            if (delivered.Count >= expected)
                all.TrySetResult();
        };

        try
        {
            await second.StartAsync(timeout: 60, watchdogTimeout: 120, ct: ct);
            await Task.WhenAny(all.Task, Task.Delay(expected > 0 ? DeliveryDeadline : TimeSpan.FromSeconds(3), ct));
        }
        finally
        {
            await second.DisposeAsync();
            await second.DropDatabaseObjectsAsync();
        }

        return [.. delivered];
    }

    // Waits until the listener's session is parked in WAITFOR (RECEIVE) on its own queue.
    private async Task WaitForReceiveAsync(string naming, CancellationToken ct)
    {
        var waiting = await PollUntilAsync(async () => await CountReceiveSessionsAsync(naming, ct) > 0, TimeSpan.FromSeconds(20), ct);
        Assert.True(waiting, "The listener never entered WAITFOR (RECEIVE).");
    }

    private async Task<int> CountReceiveSessionsAsync(string naming, CancellationToken ct)
    {
        await using var sqlConnection = new SqlConnection(ConnectionString);
        await sqlConnection.OpenAsync(ct);

        await using var sqlCommand = sqlConnection.CreateCommand();
        sqlCommand.CommandText = "SELECT COUNT(*) FROM sys.dm_exec_requests r CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) t WHERE r.session_id <> @@SPID AND r.wait_type = 'BROKER_RECEIVE_WAITFOR' AND t.text LIKE @pattern;";
        sqlCommand.Parameters.AddWithValue("@pattern", $"%{naming}_Receiver%");
        return Convert.ToInt32(await sqlCommand.ExecuteScalarAsync(ct));
    }

    // Server-side sessions still running the listener's receive, with their wait and whether the client is still attached.
    private async Task<string> DescribeReceiveSessionsAsync(string naming, CancellationToken ct)
    {
        await using var sqlConnection = new SqlConnection(ConnectionString);
        await sqlConnection.OpenAsync(ct);

        await using var sqlCommand = sqlConnection.CreateCommand();
        sqlCommand.CommandText = "SELECT CONCAT('session ', r.session_id, ' ', r.status, ' ', r.command, ' wait=', r.wait_type, ' ', r.wait_time, 'ms open_tran=', r.open_transaction_count, ' client_net=', IIF(c.session_id IS NULL, 'gone', 'attached')) FROM sys.dm_exec_requests r CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) t LEFT JOIN sys.dm_exec_connections c ON c.session_id = r.session_id WHERE r.session_id <> @@SPID AND t.text LIKE @pattern;";
        sqlCommand.Parameters.AddWithValue("@pattern", $"%{naming}_Receiver%");
        List<string> sessions = [];
        await using var reader = await sqlCommand.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
            sessions.Add(reader.GetString(0));
        return sessions.Count == 0 ? "none" : string.Join("; ", sessions);
    }

    // Where the change messages are: still on the receiver queue, stuck in transmission, or gone.
    private async Task<string> DescribeBrokerStateAsync(string naming, CancellationToken ct)
    {
        await using var sqlConnection = new SqlConnection(ConnectionString);
        await sqlConnection.OpenAsync(ct);

        await using var sqlCommand = sqlConnection.CreateCommand();
        sqlCommand.CommandText = $"SELECT CONCAT('receiver queue rows=', (SELECT COUNT(*) FROM [{BrokerSchemaName}].[{naming}_Receiver] WITH (NOLOCK)), ', transmission_queue rows=', (SELECT COUNT(*) FROM sys.transmission_queue WHERE to_service_name = @receiver), ', receive sessions=', (SELECT COUNT(*) FROM sys.dm_exec_requests r CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) t WHERE r.session_id <> @@SPID AND t.text LIKE @pattern), ', initiator endpoints=', (SELECT STRING_AGG(state_desc, '/') FROM sys.conversation_endpoints WHERE far_service = @receiver AND is_initiator = 1));";
        sqlCommand.Parameters.AddWithValue("@receiver", $"{naming}_Receiver");
        sqlCommand.Parameters.AddWithValue("@pattern", $"%{naming}_Receiver%");
        return (string)(await sqlCommand.ExecuteScalarAsync(ct))!;
    }

    private async Task InsertAsync(string name, CancellationToken ct) => await ExecuteAsync($"INSERT INTO [{TableName}] ([Name]) VALUES (N'{name}');", ct);

    private async Task ExecuteAsync(string sql, CancellationToken ct)
    {
        await using var sqlConnection = new SqlConnection(ConnectionString);
        await sqlConnection.OpenAsync(ct);

        await using var sqlCommand = sqlConnection.CreateCommand();
        sqlCommand.CommandText = sql;
        await sqlCommand.ExecuteNonQueryAsync(ct);
    }

    // Calls back with every rendered message, synchronously on the logging thread.
    private sealed class HookLogger(Action<string> onMessage) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) => onMessage(formatter(state, exception));
    }

    // Captures the matching receive command; once it is executing, LoseCancel sets SqlCommand._pendingCancel so Cancel returns without sending an attention.
    private sealed class LostCancelInjector : IObserver<DiagnosticListener>, IObserver<KeyValuePair<string, object?>>, IDisposable
    {
        private static readonly FieldInfo PendingCancel = typeof(SqlCommand).GetField("_pendingCancel", BindingFlags.Instance | BindingFlags.NonPublic)
            ?? throw new InvalidOperationException("SqlCommand._pendingCancel not found; the lost-cancel injection needs updating for this SqlClient.");

        private readonly string _marker;
        private readonly List<IDisposable> _subscriptions = [];
        private volatile SqlCommand? _command;

        public LostCancelInjector(string marker)
        {
            _marker = marker;
            _subscriptions.Add(DiagnosticListener.AllListeners.Subscribe(this));
        }

        public bool LoseCancel()
        {
            if (_command is not { } command)
                return false;

            PendingCancel.SetValue(command, true);
            return true;
        }

        public void OnNext(DiagnosticListener value)
        {
            if (value.Name == "SqlClientDiagnosticListener")
                lock (_subscriptions)
                    _subscriptions.Add(value.Subscribe(this));
        }

        public void OnNext(KeyValuePair<string, object?> value)
        {
            if (_command is not null || !value.Key.EndsWith("WriteCommandBefore", StringComparison.Ordinal) || value.Value is null)
                return;

            if (value.Value.GetType().GetProperty("Command")?.GetValue(value.Value) is SqlCommand command && command.CommandText.Contains("WAITFOR", StringComparison.Ordinal) && command.CommandText.Contains(_marker, StringComparison.Ordinal))
                _command = command;
        }

        public void OnCompleted()
        {
        }

        public void OnError(Exception error)
        {
        }

        public void Dispose()
        {
            lock (_subscriptions)
                foreach (var subscription in _subscriptions)
                    subscription.Dispose();
        }
    }

    // A loopback TCP proxy to the container that, once the client closes, keeps the server side open for a hold before closing it.
    private sealed class LateCloseProxy : IAsyncDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly string _targetHost;
        private readonly int _targetPort;
        private readonly TimeSpan _hold;
        private readonly CancellationTokenSource _cts = new();
        private readonly ConcurrentBag<Task> _relays = [];
        private readonly Task _accept;
        private bool _disposed;

        public LateCloseProxy(string targetConnectionString, TimeSpan hold)
        {
            var dataSource = new SqlConnectionStringBuilder(targetConnectionString).DataSource.Replace("tcp:", string.Empty, StringComparison.OrdinalIgnoreCase).Split(',');
            _targetHost = dataSource[0];
            _targetPort = dataSource.Length > 1 ? int.Parse(dataSource[1]) : 1433;
            _hold = hold;
            _listener.Start();
            _accept = AcceptAsync();
        }

        public string Reroute(string connectionString) => new SqlConnectionStringBuilder(connectionString) { DataSource = $"127.0.0.1,{((IPEndPoint)_listener.LocalEndpoint).Port}" }.ConnectionString;

        private async Task AcceptAsync()
        {
            try
            {
                while (true)
                {
                    var client = await _listener.AcceptTcpClientAsync(_cts.Token);
                    _relays.Add(RelayAsync(client));
                }
            }
            catch (Exception exception) when (exception is OperationCanceledException or SocketException or ObjectDisposedException)
            {
            }
        }

        private async Task RelayAsync(TcpClient client)
        {
            using var server = new TcpClient();
            using (client)
            {
                await server.ConnectAsync(_targetHost, _targetPort);
                var toClient = CopyIgnoringFaultsAsync(server.GetStream(), client.GetStream());
                await CopyIgnoringFaultsAsync(client.GetStream(), server.GetStream());

                // The client is gone; the server keeps its session, and whatever it sends is drained, until the hold ends.
                await Task.Delay(_hold);
                server.Close();
                await toClient;
            }
        }

        private static async Task CopyIgnoringFaultsAsync(Stream source, Stream destination)
        {
            var buffer = new byte[8192];
            try
            {
                int read;
                while ((read = await source.ReadAsync(buffer)) > 0)
                {
                    try
                    {
                        await destination.WriteAsync(buffer.AsMemory(0, read));
                    }
                    catch (Exception exception) when (exception is IOException or ObjectDisposedException)
                    {
                    }
                }
            }
            catch (Exception exception) when (exception is IOException or ObjectDisposedException or SocketException)
            {
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (_disposed)
                return;

            _disposed = true;
            _cts.Cancel();
            _listener.Stop();
            await _accept;
            await Task.WhenAny(Task.WhenAll(_relays), Task.Delay(_hold + TimeSpan.FromSeconds(5)));
            _cts.Dispose();
        }
    }
}