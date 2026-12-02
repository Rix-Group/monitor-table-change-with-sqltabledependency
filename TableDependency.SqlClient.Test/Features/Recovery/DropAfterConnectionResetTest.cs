using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using Microsoft.Data.SqlClient;

namespace TableDependency.SqlClient.Test.Features.Recovery;

// A failover or restart can leave pooled connections dead and reset the first new ones; the stop-time drop must ride that out, not throw and leak the objects.
public class DropAfterConnectionResetTest(DatabaseFixture databaseFixture) : SqlTableDependencyBaseTest(databaseFixture)
{
    private const string TableName = nameof(DropAfterConnectionResetTest);

    private sealed class Model
    {
        public string Name { get; set; } = string.Empty;
    }

    public override async ValueTask InitializeAsync()
        => await ExecuteAsync($"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}];"
            + $"CREATE TABLE [{TableName}] ([Id] INT IDENTITY(1, 1) NOT NULL PRIMARY KEY, [Name] NVARCHAR(100) NOT NULL);");

    public override async ValueTask DisposeAsync()
        => await ExecuteAsync($"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}];");

    [Fact]
    public async Task StopAsync_WhileConnectionsAreBeingReset_StillDropsEveryObject()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        await using var proxy = new ResettingProxy(ConnectionString);
        var dependency = await SqlTableDependency<Model>.CreateSqlTableDependencyAsync(proxy.Reroute(DependencyConnectionString), tableName: TableName, ct: ct);
        var naming = dependency.NamingPrefix;
        var received = 0;
        dependency.OnChanged += _ => Interlocked.Increment(ref received);
        await dependency.StartAsync(ct: ct);
        await ExecuteAsync($"INSERT INTO [{TableName}] (Name) VALUES ('before');");
        Assert.True(await PollUntilAsync(() => Task.FromResult(Volatile.Read(ref received) >= 1), TimeSpan.FromSeconds(30), ct));

        // ACT
        proxy.Break(resetNextConnections: 3);
        var exception = await Record.ExceptionAsync(() => dependency.StopAsync());

        // ASSERT
        Assert.Null(exception);
        Assert.True(await AreAllDbObjectDisposedAsync(naming, ct));
    }

    private async Task ExecuteAsync(string sql)
    {
        await using var sqlConnection = new SqlConnection(ConnectionString);
        await sqlConnection.OpenAsync(CancellationToken.None);
        await using var sqlCommand = sqlConnection.CreateCommand();
        sqlCommand.CommandText = sql;
        await sqlCommand.ExecuteNonQueryAsync(CancellationToken.None);
    }

    // Loopback proxy to the container. Break() severs every open relay (dead pooled connections) and resets the next N new connections at once, as a restarting server does.
    private sealed class ResettingProxy : IAsyncDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly string _targetHost;
        private readonly int _targetPort;
        private readonly CancellationTokenSource _cts = new();
        private readonly ConcurrentDictionary<TcpClient, TcpClient> _relays = new();
        private readonly Task _accept;
        private int _resetNext;

        public ResettingProxy(string targetConnectionString)
        {
            var dataSource = new SqlConnectionStringBuilder(targetConnectionString).DataSource.Replace("tcp:", string.Empty, StringComparison.OrdinalIgnoreCase).Split(',');
            _targetHost = dataSource[0];
            _targetPort = dataSource.Length > 1 ? int.Parse(dataSource[1]) : 1433;
            _listener.Start();
            _accept = AcceptAsync();
        }

        public string Reroute(string connectionString) => new SqlConnectionStringBuilder(connectionString) { DataSource = $"127.0.0.1,{((IPEndPoint)_listener.LocalEndpoint).Port}" }.ConnectionString;

        public void Break(int resetNextConnections)
        {
            Volatile.Write(ref _resetNext, resetNextConnections);
            foreach (var (client, server) in _relays)
            {
                Reset(client);
                server.Close();
            }
        }

        private static void Reset(TcpClient client)
        {
            client.LingerState = new LingerOption(true, 0);
            client.Close();
        }

        private async Task AcceptAsync()
        {
            try
            {
                while (true)
                {
                    var client = await _listener.AcceptTcpClientAsync(_cts.Token);
                    if (Interlocked.Decrement(ref _resetNext) >= 0)
                    {
                        Reset(client);
                        continue;
                    }

                    _ = RelayAsync(client);
                }
            }
            catch (Exception exception) when (exception is OperationCanceledException or SocketException or ObjectDisposedException)
            {
            }
        }

        private async Task RelayAsync(TcpClient client)
        {
            var server = new TcpClient();
            try
            {
                await server.ConnectAsync(_targetHost, _targetPort);
                _relays[client] = server;
                await Task.WhenAny(CopyAsync(client.GetStream(), server.GetStream()), CopyAsync(server.GetStream(), client.GetStream()));
            }
            catch (Exception exception) when (exception is IOException or ObjectDisposedException or SocketException or InvalidOperationException)
            {
            }
            finally
            {
                _relays.TryRemove(client, out _);
                client.Close();
                server.Close();
            }
        }

        private static async Task CopyAsync(Stream source, Stream destination)
        {
            var buffer = new byte[8192];
            try
            {
                int read;
                while ((read = await source.ReadAsync(buffer)) > 0)
                    await destination.WriteAsync(buffer.AsMemory(0, read));
            }
            catch (Exception exception) when (exception is IOException or ObjectDisposedException or SocketException)
            {
            }
        }

        public async ValueTask DisposeAsync()
        {
            await _cts.CancelAsync();
            _listener.Stop();
            await _accept;
            foreach (var (client, server) in _relays)
            {
                client.Close();
                server.Close();
            }
            _cts.Dispose();
        }
    }
}