using System.Collections.Concurrent;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using TableDependency.SqlClient.Base.EventArgs;
using TableDependency.SqlClient.Hosting;
using TableDependency.SqlClient.Test.Support;

namespace TableDependency.SqlClient.Test.Features.Hosting;

// The worker against a real persisted listener: what the unit tests fake (rollback, redelivery, restart, a killed session) happens here for real.
public sealed class SqlTableDependencyWorkerDatabaseTest(DatabaseFixture databaseFixture) : SqlTableDependencyBaseTest(databaseFixture)
{
    private const string TableName = nameof(SqlTableDependencyWorkerDatabaseTest);
    private const string Poison = "poison";
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(60);

    private readonly string _login = $"worker_{Guid.NewGuid():N}";
    private readonly List<string> _persistentIds = [];

    public sealed class NameOnly
    {
        public string Name { get; set; } = string.Empty;
    }

    public sealed class Model
    {
        public int Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    public override async ValueTask InitializeAsync()
        => await ExecuteAsync($"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}]; CREATE TABLE [{TableName}] ([Id] INT IDENTITY(1, 1) NOT NULL PRIMARY KEY, [Name] NVARCHAR(100) NOT NULL);", TestContext.Current.CancellationToken);

    public override async ValueTask DisposeAsync()
    {
        foreach (var persistentId in _persistentIds)
        {
            await using var cleanup = await new Builder(DependencyConnectionString, persistentId).BuildAsync(ct: CancellationToken.None);
            await cleanup.DropDatabaseObjectsAsync();
        }

        await ExecuteAsync($"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}];", CancellationToken.None);
    }

    // The receive is sized for one change of the current model, so in steady state each poison row is its own receive.
    [Fact]
    public async Task OptedIn_PoisonRows_AreEachSetAsideOnce_AndLaterChangesDeliver()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        await using var worker = await StartWorkerAsync(NewPersistentId(), w => w.MaxChangeAttempts = 2, ct);

        // ACT
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name]) VALUES (N'{Poison}'), (N'{Poison}');", ct);
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name]) VALUES (N'good');", ct);
        var delivered = await PollUntilAsync(() => Task.FromResult(worker.Handled.Any(e => e.Entity.Name == "good")), Wait, ct);
        await worker.StopAsync(ct);

        // ASSERT
        Assert.True(delivered, "The change behind the poison rows was never delivered.");
        Assert.Equal(2, worker.SetAside.Count);
        Assert.Equal(2, worker.SetAside.Select(e => e.ChangeId).Distinct().Count());
        Assert.All(worker.SetAside, e => Assert.Equal(Poison, e.Entity.Name));
    }

    // The life-critical default: no skipping, so a poison row stops the table and alarms, then everything drains once it is fixed.
    [Fact]
    public async Task ByDefault_PoisonRowHaltsAndEscalates_ThenEverythingDeliversOnceFixed()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        await using var worker = await StartWorkerAsync(NewPersistentId(), w => w.MaxConsecutiveFailures = 3, ct);

        // ACT - poison first, then a good row queued behind it.
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name]) VALUES (N'{Poison}');", ct);
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name]) VALUES (N'good');", ct);
        var escalated = await PollUntilAsync(() => Task.FromResult(worker.Health.Reason?.Contains("manual intervention required") is true), Wait, ct);

        // Well past any attempt limit a worker might skip at, so a skip would have happened by now.
        var keptFailing = await PollUntilAsync(() => Task.FromResult(worker.Attempts.Count(e => e.Entity.Name == Poison) >= 8), Wait, ct);
        var goodWhileHalted = worker.Handled.Any(e => e.Entity.Name == "good");
        var setAsideWhileHalted = worker.SetAside.Count;

        worker.Fixed = true;
        var drained = await PollUntilAsync(() => Task.FromResult(worker.Handled.Any(e => e.Entity.Name == "good")), Wait, ct);
        await worker.StopAsync(ct);

        // ASSERT
        Assert.True(escalated, "The worker never escalated on a change that kept failing.");
        Assert.True(keptFailing, "The poison row was not retried past eight attempts.");
        Assert.Equal(0, setAsideWhileHalted);
        Assert.False(goodWhileHalted, "A change behind the poison row was delivered past it.");
        Assert.True(drained, "The queue did not drain once the handler was fixed.");
        Assert.Contains(worker.Handled, e => e.Entity.Name == Poison);
        Assert.Empty(worker.SetAside);
    }

    // The review case for real: changes queued under an older, shorter model contract are smaller than the receive, so one receive holds two of them and a rollback redelivers both.
    [Fact]
    public async Task OptedIn_TwoPoisonChangesInOneReceive_AreEachSetAsideOnce_AndTheQueueDrains()
    {
        // ARRANGE - deploy under a model mapping only Name, then queue two poison changes and a good one under that contract.
        var ct = TestContext.Current.CancellationToken;
        var persistentId = NewPersistentId();
        await using (var old = await SqlTableDependency<NameOnly>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, persistentId: persistentId, ct: ct))
        {
            old.OnChanged += _ => { };
            await old.StartAsync(timeout: 60, watchdogTimeout: 120, ct: ct);
            await old.StopAsync();
        }

        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name]) VALUES (N'{Poison}');", ct);
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name]) VALUES (N'{Poison}');", ct);
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name]) VALUES (N'good');", ct);

        // ACT - the worker's model maps Id and Name, so it receives more messages at a time than one old change holds.
        await using var worker = await StartWorkerAsync(persistentId, w => w.MaxChangeAttempts = 2, ct, waitForConnection: false);
        var delivered = await PollUntilAsync(() => Task.FromResult(worker.Handled.Any(e => e.Entity.Name == "good")), Wait, ct);
        await worker.StopAsync(ct);

        // ASSERT
        Assert.True(delivered, "The change behind two poison changes sharing a receive was never delivered.");
        Assert.Equal(2, worker.SetAside.Select(e => e.ChangeId).Distinct().Count());
        Assert.Equal(2, worker.SetAside.Count);
    }

    // Failure counts are in memory; what must survive a restart is the change itself.
    [Fact]
    public async Task RestartWhileRetrying_TheChangeIsDeliveredByTheNextWorker()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var persistentId = NewPersistentId();

        Guid? failedChangeId;
        await using (var first = await StartWorkerAsync(persistentId, _ => { }, ct))
        {
            await ExecuteAsync($"INSERT INTO [{TableName}] ([Name]) VALUES (N'{Poison}');", ct);
            var retried = await PollUntilAsync(() => Task.FromResult(first.Attempts.Count >= 2), Wait, ct);
            Assert.True(retried, "The first worker never retried the failing change.");
            failedChangeId = first.Attempts.First().ChangeId;
            await first.StopAsync(ct);
        }

        // ACT
        await using var second = await StartWorkerAsync(persistentId, w => w.Fixed = true, ct);
        var delivered = await PollUntilAsync(() => Task.FromResult(second.Handled.Any(e => e.Entity.Name == Poison)), Wait, ct);
        await second.StopAsync(ct);

        // ASSERT
        Assert.True(delivered, "The change failing when the first worker stopped was lost.");
        Assert.NotNull(failedChangeId);
        Assert.Equal(failedChangeId, second.Handled.First(e => e.Entity.Name == Poison).ChangeId);
    }

    [Fact]
    public async Task ListenerSessionKilled_WorkerKeepsDelivering()
    {
        // ARRANGE - a dedicated login, so the kill cannot reach other tests' sessions.
        var ct = TestContext.Current.CancellationToken;
        var connectionString = await SqlServerPrincipalFactory.CreateLoginAsync(ConnectionString, _login, [.. SqlServerPrincipalFactory.LegacyDatabasePermissions, "CONTROL"], extraStatements: [], ct);
        await using var worker = await StartWorkerAsync(NewPersistentId(), w => w.Fixed = true, ct, connectionString);

        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name]) VALUES (N'before');", ct);
        Assert.True(await PollUntilAsync(() => Task.FromResult(worker.Handled.Any(e => e.Entity.Name == "before")), Wait, ct), "Nothing was delivered before the kill.");

        // ACT
        await ExecuteAsync($"DECLARE @kill NVARCHAR(MAX) = N''; SELECT @kill += N'KILL ' + CONVERT(NVARCHAR(10), session_id) + N';' FROM sys.dm_exec_sessions WHERE login_name = N'{_login}' AND session_id <> @@SPID; EXEC(@kill);", ct);
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name]) VALUES (N'after');", ct);
        var delivered = await PollUntilAsync(() => Task.FromResult(worker.Handled.Any(e => e.Entity.Name == "after")), Wait, ct);
        await worker.StopAsync(ct);

        // ASSERT
        Assert.True(delivered, "The change made after the session was killed was never delivered.");
    }

    private string NewPersistentId()
    {
        var persistentId = $"worker_{Guid.NewGuid():N}";
        _persistentIds.Add(persistentId);
        return persistentId;
    }

    // Deploys the persisted objects first, so a change inserted straight after start is already captured by the trigger.
    private async Task<DbWorker> StartWorkerAsync(string persistentId, Action<DbWorker> configure, CancellationToken ct, string? connectionString = null, bool waitForConnection = true)
    {
        var builder = new Builder(connectionString ?? DependencyConnectionString, persistentId);
        var worker = new DbWorker(new SqlConnectionProbe(connectionString ?? DependencyConnectionString), builder, new TableDependencyWorkerHealth())
        {
            Delay = TimeSpan.FromSeconds(0.2),
            MaxDelay = TimeSpan.FromSeconds(0.5)
        };
        configure(worker);

        await worker.StartAsync(ct);
        if (!waitForConnection)
            return worker;

        var listening = await PollUntilAsync(() => Task.FromResult(worker.Health.IsHealthy && worker.Connected), Wait, ct);
        Assert.True(listening, "The worker never connected.");
        return worker;
    }

    private async Task ExecuteAsync(string sql, CancellationToken ct)
    {
        await using var connection = new SqlConnection(ConnectionString);
        await connection.OpenAsync(ct);
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        await command.ExecuteNonQueryAsync(ct);
    }

    private sealed class Builder : SqlTableDependencyBuilder<Model>
    {
        public Builder(string connectionString, string persistentId) : base(connectionString)
        {
            TableName = SqlTableDependencyWorkerDatabaseTest.TableName;
            PersistentId = persistentId;
        }
    }

    // Fails every poison row until Fixed; SetAside stands in for the durable store a real hook writes to.
    private sealed class DbWorker(ISqlServerProbe probe, Builder builder, TableDependencyWorkerHealth health)
        : SqlTableDependencyWorker<Model>(NullLogger.Instance, Substitute.For<IHostApplicationLifetime>(), Substitute.For<IServiceProvider>(), probe, builder, health)
    {

        public ConcurrentQueue<RecordChangedEventArgs<Model>> Attempts { get; } = [];

        public ConcurrentQueue<RecordChangedEventArgs<Model>> Handled { get; } = [];

        public ConcurrentQueue<RecordChangedEventArgs<Model>> SetAside { get; } = [];

        public volatile bool Fixed;

        public volatile bool Connected;

        public TableDependencyWorkerHealth Health { get; } = health;

        protected override string WorkerName => "Database Test Worker";

        protected override Task HandleChangeAsync(RecordChangedEventArgs<Model> e, CancellationToken ct)
        {
            Attempts.Enqueue(e);
            if (e.Entity.Name == Poison && !Fixed)
                throw new InvalidOperationException("poison row");

            Handled.Enqueue(e);
            return Task.CompletedTask;
        }

        protected override Task OnPoisonChangeAsync(RecordChangedEventArgs<Model> e, Exception exception, int attempts, CancellationToken ct)
        {
            SetAside.Enqueue(e);
            return Task.CompletedTask;
        }

        protected override Task OnStatusChangedAsync(StatusChangedEventArgs e)
        {
            if (e.Status is TableDependency.SqlClient.Base.Enums.TableDependencyStatus.WaitingForNotification)
                Connected = true;

            return Task.CompletedTask;
        }
    }
}