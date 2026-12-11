using System.Collections.Concurrent;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using TableDependency.SqlClient.Base.Enums;
using TableDependency.SqlClient.Base.Interfaces;
using TableDependency.SqlClient.EntityFrameworkCore.Changes;
using TableDependency.SqlClient.EntityFrameworkCore.Extensions;

namespace TableDependency.SqlClient.Test.Features.EntityFrameworkCore;

// The EF Core listener against a real table: entities through the model's converters, tracked by default, own saves not heard.
public sealed class EntityChangeListenerDatabaseTest(DatabaseFixture databaseFixture) : SqlTableDependencyBaseTest(databaseFixture)
{
    private const string TableName = nameof(EntityChangeListenerDatabaseTest);
    private const string KeyedTableName = nameof(EntityChangeListenerDatabaseTest) + "Keyed";
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(60);
    private static readonly TimeSpan Quiet = TimeSpan.FromSeconds(5);

    public enum WidgetStatus
    {
        Draft,
        Live
    }

    public sealed class Widget
    {
        public int Id { get; set; }
        public string Name { get; set; } = string.Empty;
        public WidgetStatus Status { get; set; }
        public DateOnly Due { get; set; }
        public string? Label { get; set; } = "default";
    }

    public sealed class Keyed
    {
        public int Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    public sealed class WidgetContext(DbContextOptions<WidgetContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<Widget>(widget =>
            {
                widget.ToTable(TableName);
                widget.HasTableDependencyTrigger();
                widget.Property(w => w.Name).HasMaxLength(100);
                widget.Property(w => w.Status).HasConversion<string>().HasMaxLength(20);
                widget.Property(w => w.Label).HasMaxLength(100);
                widget.Property<string>("Note").HasMaxLength(100);
            });
            modelBuilder.Entity<Keyed>(keyed =>
            {
                keyed.ToTable(KeyedTableName);
                keyed.HasTableDependencyTrigger();
                keyed.Property(k => k.Id).ValueGeneratedNever();
            });
        }
    }

    // What each handled change looked like, copied while its context was still open.
    public sealed record Seen(EntityChangeKind Kind, string Name, WidgetStatus Status, DateOnly Due, string? Note, EntityState? EntryState, bool HasContext, string? OriginalName, string[]? Modified)
    {
        public string? Label { get; init; }
        public bool NoteModified { get; init; }
        public Guid? ChangeId { get; init; }
    }

    public sealed class Recorder
    {
        public ConcurrentQueue<Seen> Changes { get; } = new();
        public ConcurrentQueue<string> Order { get; } = new();
        public ConcurrentQueue<DbContext> Contexts { get; } = new();
        public ConcurrentQueue<(Guid? ChangeId, string? OriginalName, int ModifiedCount)> Keyed { get; } = new();
        public int FailuresLeft;
    }

    // Records every change; on an insert named "touch" it renames the row and saves through the change's own context.
    public sealed class WidgetHandler(Recorder recorder) : IEntityChangeHandler<Widget>
    {
        public async Task HandleAsync(EntityChange<Widget> change, CancellationToken ct)
        {
            recorder.Order.Enqueue("first");

            if (change.Context is { } changeContext)
                recorder.Contexts.Enqueue(changeContext);

            recorder.Changes.Enqueue(new Seen(
                change.Kind,
                change.Entity.Name,
                change.Entity.Status,
                change.Entity.Due,
                (string?)change.Values.GetValueOrDefault("Note"),
                change.Entry?.State,
                change.Context is not null,
                change.Original?.Name,
                change.ModifiedProperties?.Select(p => p.Name).Order().ToArray())
            {
                Label = change.Entity.Label,
                NoteModified = change.Entry?.Property("Note").IsModified ?? false,
                ChangeId = change.ChangeId
            });

            if (Interlocked.Decrement(ref recorder.FailuresLeft) >= 0)
                throw new InvalidOperationException("Failing on purpose, so the change is redelivered.");

            if (change is { Kind: EntityChangeKind.Added, Entity.Name: "touch", Context: { } context })
            {
                change.Entity.Name = "touched";
                await context.SaveChangesAsync(ct);
            }
        }
    }

    // Runs after WidgetHandler, to prove handlers run in order on one change's context.
    public sealed class SecondHandler(Recorder recorder) : IEntityChangeHandler<Widget>
    {
        public Task HandleAsync(EntityChange<Widget> change, CancellationToken ct)
        {
            recorder.Order.Enqueue("second");

            if (change.Context is { } context)
                recorder.Contexts.Enqueue(context);

            return Task.CompletedTask;
        }
    }

    public sealed class KeyedHandler(Recorder recorder) : IEntityChangeHandler<Keyed>
    {
        public Task HandleAsync(EntityChange<Keyed> change, CancellationToken ct)
        {
            if (change.Kind is EntityChangeKind.Modified)
                recorder.Keyed.Enqueue((change.ChangeId, change.Original?.Name, change.ModifiedProperties?.Count ?? -1));
            return Task.CompletedTask;
        }
    }

    public override async ValueTask InitializeAsync()
        => await ExecuteAsync(
            $"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}]; CREATE TABLE [{TableName}] ([Id] INT IDENTITY(1, 1) NOT NULL PRIMARY KEY, [Name] NVARCHAR(100) NOT NULL, [Status] NVARCHAR(20) NOT NULL, [Due] DATE NOT NULL, [Label] NVARCHAR(100) NULL, [Note] NVARCHAR(100) NULL);" +
            $"IF OBJECT_ID('{KeyedTableName}', 'U') IS NOT NULL DROP TABLE [{KeyedTableName}]; CREATE TABLE [{KeyedTableName}] ([Id] INT NOT NULL PRIMARY KEY, [Name] NVARCHAR(100) NOT NULL);",
            TestContext.Current.CancellationToken);

    public override async ValueTask DisposeAsync()
        => await ExecuteAsync($"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}]; IF OBJECT_ID('{KeyedTableName}', 'U') IS NOT NULL DROP TABLE [{KeyedTableName}];", CancellationToken.None);

    [Fact]
    public async Task ByDefault_Insert_IsTrackedUnchanged_ThroughTheModelsConverters()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var (host, recorder) = await StartAsync(o => o.Tracking = true, ct);

        // ACT
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name], [Status], [Due], [Note]) VALUES (N'one', N'Live', '2026-12-11', N'shadow');", ct);
        var seen = await NextAsync(recorder, ct);
        await host.StopAsync(ct);

        // ASSERT
        Assert.Equal(new Seen(EntityChangeKind.Added, "one", WidgetStatus.Live, new DateOnly(2026, 12, 11), "shadow", EntityState.Unchanged, true, null, null) { ChangeId = seen.ChangeId }, seen with { Label = null });
        Assert.NotNull(seen.ChangeId);
    }

    [Fact]
    public async Task ShadowProperty_IsAttachedUnmodified()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var (host, recorder) = await StartAsync(null, ct);

        // ACT
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name], [Status], [Due], [Note]) VALUES (N'shadowed', N'Live', '2026-12-11', N'kept');", ct);
        var seen = await NextAsync(recorder, ct);
        await host.StopAsync(ct);

        // ASSERT
        Assert.Equal(("kept", false), (seen.Note, seen.NoteModified));
    }

    [Fact]
    public async Task NullAndEmptyColumns_AreNullAndEmptyOnTheEntity_NotItsInitializer()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var (host, recorder) = await StartAsync(null, ct);

        // ACT
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name], [Status], [Due], [Label]) VALUES (N'', N'Draft', '2026-01-01', NULL);", ct);
        var seen = await NextAsync(recorder, ct);
        await host.StopAsync(ct);

        // ASSERT
        Assert.Equal((string.Empty, (string?)null), (seen.Name, seen.Label));
    }

    [Fact]
    public async Task Update_ReportsTheOriginalAndOnlyTheModifiedProperties()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name], [Status], [Due]) VALUES (N'before', N'Draft', '2026-01-01');", ct);
        var (host, recorder) = await StartAsync(null, ct);

        // ACT
        await ExecuteAsync($"UPDATE [{TableName}] SET [Name] = N'after';", ct);
        var seen = await NextAsync(recorder, ct);
        await host.StopAsync(ct);

        // ASSERT
        Assert.Equal((EntityChangeKind.Modified, "after", "before", EntityState.Unchanged), (seen.Kind, seen.Name, seen.OriginalName, seen.EntryState));
        Assert.Equal(["Name"], seen.Modified ?? []);
    }

    [Fact]
    public async Task MultiRowUpdateOfTheKey_HasNoOriginalOrModifiedProperties()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        await ExecuteAsync($"INSERT INTO [{KeyedTableName}] ([Id], [Name]) VALUES (1, N'a'), (2, N'b');", ct);
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddDbContext<WidgetContext>(o => o.UseSqlServer(ConnectionString));
        builder.Services.AddSingleton<Recorder>();
        builder.Services.AddEntityChangeListener<WidgetContext>(l => l.Listen<Keyed, KeyedHandler>(o => o.RetryDelay = TimeSpan.FromSeconds(1)));
        using var host = builder.Build();
        await host.StartAsync(ct);
        await WaitForTriggerAsync(KeyedTableName, ct);
        var recorder = host.Services.GetRequiredService<Recorder>();

        // ACT
        await ExecuteAsync($"UPDATE [{KeyedTableName}] SET [Id] = 3 - [Id];", ct);
        var arrived = await PollUntilAsync(() => Task.FromResult(recorder.Keyed.Count >= 2), Wait, ct);
        await host.StopAsync(ct);

        // ASSERT
        Assert.True(arrived, "The updates never arrived.");
        Assert.All(recorder.Keyed, k => Assert.Equal(((string?)null, -1), (k.OriginalName, k.ModifiedCount)));
    }

    [Fact]
    public async Task Delete_HasTheOldRowButNoEntry()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name], [Status], [Due]) VALUES (N'gone', N'Live', '2026-01-01');", ct);
        var (host, recorder) = await StartAsync(null, ct);

        // ACT
        await ExecuteAsync($"DELETE FROM [{TableName}];", ct);
        var seen = await NextAsync(recorder, ct);
        await host.StopAsync(ct);

        // ASSERT
        Assert.Equal((EntityChangeKind.Deleted, "gone", (EntityState?)null, true), (seen.Kind, seen.Name, seen.EntryState, seen.HasContext));
    }

    [Fact]
    public async Task NoTracking_HasNoContextOrEntry()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var (host, recorder) = await StartAsync(o => o.Tracking = false, ct);

        // ACT
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name], [Status], [Due]) VALUES (N'plain', N'Draft', '2026-01-01');", ct);
        var seen = await NextAsync(recorder, ct);
        await host.StopAsync(ct);

        // ASSERT
        Assert.Equal(("plain", (EntityState?)null, false), (seen.Name, seen.EntryState, seen.HasContext));
    }

    [Fact]
    public async Task HandlersOwnSave_IsNotHeard_ButOtherWritersStillAre()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var (host, recorder) = await StartAsync(null, ct);

        // ACT - the handler renames "touch" through its own context; the later insert proves the listener is still delivering.
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name], [Status], [Due]) VALUES (N'touch', N'Draft', '2026-01-01');", ct);
        await NextAsync(recorder, ct);
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name], [Status], [Due]) VALUES (N'later', N'Draft', '2026-01-01');", ct);
        var next = await NextAsync(recorder, ct);
        await host.StopAsync(ct);

        // ASSERT
        Assert.Equal((EntityChangeKind.Added, "later"), (next.Kind, next.Name));
        Assert.Equal("touched", await ScalarAsync($"SELECT [Name] FROM [{TableName}] WHERE [Name] LIKE N'touch%';", ct));
    }

    [Fact]
    public async Task IgnoreOwnChangesOff_HandlersOwnSaveIsHeard()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var (host, recorder) = await StartAsync(o => o.IgnoreOwnChanges = false, ct);

        // ACT
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name], [Status], [Due]) VALUES (N'touch', N'Draft', '2026-01-01');", ct);
        await NextAsync(recorder, ct);
        var own = await NextAsync(recorder, ct);
        await host.StopAsync(ct);

        // ASSERT
        Assert.Equal((EntityChangeKind.Modified, "touched", "touch"), (own.Kind, own.Name, own.OriginalName));
    }

    [Fact]
    public async Task CallersFilter_IsCombinedWithTheOwnChangesFilter()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var (host, recorder) = await StartAsync(o => o.Filter = new RawFilter("[Name] <> N'skip'"), ct);

        // ACT
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name], [Status], [Due]) VALUES (N'skip', N'Draft', '2026-01-01');", ct);
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name], [Status], [Due]) VALUES (N'touch', N'Draft', '2026-01-01');", ct);
        var touch = await NextAsync(recorder, ct);
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name], [Status], [Due]) VALUES (N'kept', N'Draft', '2026-01-01');", ct);
        var kept = await NextAsync(recorder, ct);
        await host.StopAsync(ct);

        // ASSERT - "skip" is filtered by the caller's filter and the handler's rename of "touch" by the own-changes filter.
        Assert.Equal(("touch", "kept", 0), (touch.Name, kept.Name, recorder.Changes.Count));
    }

    [Fact]
    public async Task NotifyOnInsert_UpdatesAreNotDelivered()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var (host, recorder) = await StartAsync(o => o.NotifyOn = NotifyOn.Insert, ct);

        // ACT
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name], [Status], [Due]) VALUES (N'new', N'Draft', '2026-01-01');", ct);
        await NextAsync(recorder, ct);
        await ExecuteAsync($"UPDATE [{TableName}] SET [Name] = N'changed';", ct);
        var updateArrived = await PollUntilAsync(() => Task.FromResult(!recorder.Changes.IsEmpty), Quiet, ct);
        await host.StopAsync(ct);

        // ASSERT
        Assert.False(updateArrived);
    }

    [Fact]
    public async Task SeveralHandlers_RunInOrderOnOneContext()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var (host, recorder) = await StartAsync(null, ct, s => s.AddScoped<IEntityChangeHandler<Widget>, SecondHandler>());

        // ACT
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name], [Status], [Due]) VALUES (N'pair', N'Draft', '2026-01-01');", ct);
        await NextAsync(recorder, ct);
        await PollUntilAsync(() => Task.FromResult(recorder.Order.Count >= 2), Wait, ct);
        await host.StopAsync(ct);

        // ASSERT
        Assert.Equal(["first", "second"], recorder.Order);
        Assert.Same(recorder.Contexts.First(), recorder.Contexts.Last());
    }

    [Fact]
    public async Task ContextFromTheFactory_IsDisposedOnceTheHandlersHaveRun()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var (host, recorder) = await StartAsync(null, ct, factory: true);

        // ACT
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name], [Status], [Due]) VALUES (N'factory', N'Draft', '2026-01-01');", ct);
        var seen = await NextAsync(recorder, ct);
        var context = Assert.Single(recorder.Contexts);
        var disposed = await PollUntilAsync(() => Task.FromResult(Record.Exception(() => context.Model) is ObjectDisposedException), Wait, ct);
        await host.StopAsync(ct);

        // ASSERT
        Assert.Equal(("factory", EntityState.Unchanged, true), (seen.Name, seen.EntryState, disposed));
    }

    [Fact]
    public async Task Persisted_HandlerThatThrows_GetsTheSameChangeAgain()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var persistentId = $"ef-{Guid.NewGuid():N}";
        var (host, recorder) = await StartAsync(o => o.PersistentId = persistentId, ct, before: r => r.FailuresLeft = 1);

        try
        {
            // ACT
            await ExecuteAsync($"INSERT INTO [{TableName}] ([Name], [Status], [Due]) VALUES (N'again', N'Draft', '2026-01-01');", ct);
            var first = await NextAsync(recorder, ct);
            var second = await NextAsync(recorder, ct);

            // ASSERT
            Assert.Equal(("again", "again"), (first.Name, second.Name));
            Assert.NotNull(first.ChangeId);
            Assert.Equal(first.ChangeId, second.ChangeId);
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
            await using var cleanup = await SqlTableDependency<System.Dynamic.ExpandoObject>.CreateSqlTableDependencyAsync(DependencyConnectionString, tableName: TableName, includeOldEntity: true, persistentId: persistentId, ct: CancellationToken.None);
            await cleanup.DropDatabaseObjectsAsync();
        }
    }

    private sealed class RawFilter(string sql) : ITableDependencyFilter
    {
        public string Translate() => sql;
    }

    private async Task<(IHost Host, Recorder Recorder)> StartAsync(Action<EntityChangeListenerOptions>? configure, CancellationToken ct, Action<IServiceCollection>? register = null, bool factory = false, Action<Recorder>? before = null)
    {
        var builder = Host.CreateApplicationBuilder();

        if (factory)
            builder.Services.AddDbContextFactory<WidgetContext>(o => o.UseSqlServer(ConnectionString));
        else
            builder.Services.AddDbContext<WidgetContext>(o => o.UseSqlServer(ConnectionString));

        builder.Services.AddSingleton<Recorder>();
        builder.Services.AddEntityChangeListener<WidgetContext>(l => l.Listen<Widget, WidgetHandler>(o =>
        {
            o.RetryDelay = TimeSpan.FromSeconds(1);
            configure?.Invoke(o);
        }));
        register?.Invoke(builder.Services);
        var host = builder.Build();
        before?.Invoke(host.Services.GetRequiredService<Recorder>());
        await host.StartAsync(ct);
        await WaitForTriggerAsync(TableName, ct);
        return (host, host.Services.GetRequiredService<Recorder>());
    }

    // From the trigger on, a change is queued for the listener.
    private async Task WaitForTriggerAsync(string table, CancellationToken ct)
    {
        var listening = await PollUntilAsync(async () => await ScalarAsync($"SELECT COUNT(*) FROM sys.triggers WHERE parent_id = OBJECT_ID(N'{table}');", ct) is int count and > 0, Wait, ct);
        Assert.True(listening, "The listener never put its trigger on the table.");
    }

    private static async Task<Seen> NextAsync(Recorder recorder, CancellationToken ct)
    {
        Seen? seen = null;
        var arrived = await PollUntilAsync(() => Task.FromResult(recorder.Changes.TryDequeue(out seen)), Wait, ct);
        Assert.True(arrived, "No change arrived.");
        return seen!;
    }

    private async Task ExecuteAsync(string sql, CancellationToken ct)
    {
        await using var connection = new SqlConnection(ConnectionString);
        await connection.OpenAsync(ct);
        await using var command = new SqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private async Task<object?> ScalarAsync(string sql, CancellationToken ct)
    {
        await using var connection = new SqlConnection(ConnectionString);
        await connection.OpenAsync(ct);
        await using var command = new SqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(ct);
    }
}