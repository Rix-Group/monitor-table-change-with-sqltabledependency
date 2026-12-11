using System.Collections.Concurrent;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using TableDependency.SqlClient.EntityFrameworkCore.Changes;
using TableDependency.SqlClient.EntityFrameworkCore.Extensions;

namespace TableDependency.SqlClient.Test.Features.EntityFrameworkCore;

// The EF Core listener against a real table: entities through the model's converters, tracked by default, own saves not heard.
public sealed class EntityChangeListenerDatabaseTest(DatabaseFixture databaseFixture) : SqlTableDependencyBaseTest(databaseFixture)
{
    private const string TableName = nameof(EntityChangeListenerDatabaseTest);
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(60);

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
    }

    public sealed class WidgetContext(DbContextOptions<WidgetContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
            => modelBuilder.Entity<Widget>(widget =>
            {
                widget.ToTable(TableName);
                widget.HasTableDependencyTrigger();
                widget.Property(w => w.Name).HasMaxLength(100);
                widget.Property(w => w.Status).HasConversion<string>().HasMaxLength(20);
                widget.Property<string>("Note").HasMaxLength(100);
            });
    }

    // What each handled change looked like, copied while its context was still open.
    public sealed record Seen(EntityChangeKind Kind, string Name, WidgetStatus Status, DateOnly Due, string? Note, EntityState? EntryState, bool HasContext, string? OriginalName, string[]? Modified);

    public sealed class Recorder
    {
        public ConcurrentQueue<Seen> Changes { get; } = new();
    }

    // Records every change; on an insert named "touch" it renames the row and saves through the change's own context.
    public sealed class WidgetHandler(Recorder recorder) : IEntityChangeHandler<Widget>
    {
        public async Task HandleAsync(EntityChange<Widget> change, CancellationToken ct)
        {
            recorder.Changes.Enqueue(new Seen(
                change.Kind,
                change.Entity.Name,
                change.Entity.Status,
                change.Entity.Due,
                (string?)change.Values.GetValueOrDefault("Note"),
                change.Entry?.State,
                change.Context is not null,
                change.Original?.Name,
                change.ModifiedProperties?.Select(p => p.Name).Order().ToArray()));

            if (change is { Kind: EntityChangeKind.Added, Entity.Name: "touch", Context: { } context })
            {
                change.Entity.Name = "touched";
                await context.SaveChangesAsync(ct);
            }
        }
    }

    public override async ValueTask InitializeAsync()
        => await ExecuteAsync($"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}]; CREATE TABLE [{TableName}] ([Id] INT IDENTITY(1, 1) NOT NULL PRIMARY KEY, [Name] NVARCHAR(100) NOT NULL, [Status] NVARCHAR(20) NOT NULL, [Due] DATE NOT NULL, [Note] NVARCHAR(100) NULL);", TestContext.Current.CancellationToken);

    public override async ValueTask DisposeAsync()
        => await ExecuteAsync($"IF OBJECT_ID('{TableName}', 'U') IS NOT NULL DROP TABLE [{TableName}];", CancellationToken.None);

    [Fact]
    public async Task ByDefault_Insert_IsTrackedUnchanged_ThroughTheModelsConverters()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var (host, recorder) = await StartAsync(tracking: true, ct);

        // ACT
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name], [Status], [Due], [Note]) VALUES (N'one', N'Live', '2026-12-11', N'shadow');", ct);
        var seen = await NextAsync(recorder, ct);
        await host.StopAsync(ct);

        // ASSERT
        Assert.Equal(new Seen(EntityChangeKind.Added, "one", WidgetStatus.Live, new DateOnly(2026, 12, 11), "shadow", EntityState.Unchanged, true, null, null), seen);
    }

    [Fact]
    public async Task Update_ReportsTheOriginalAndOnlyTheModifiedProperties()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name], [Status], [Due]) VALUES (N'before', N'Draft', '2026-01-01');", ct);
        var (host, recorder) = await StartAsync(tracking: true, ct);

        // ACT
        await ExecuteAsync($"UPDATE [{TableName}] SET [Name] = N'after';", ct);
        var seen = await NextAsync(recorder, ct);
        await host.StopAsync(ct);

        // ASSERT
        Assert.Equal((EntityChangeKind.Modified, "after", "before", EntityState.Unchanged), (seen.Kind, seen.Name, seen.OriginalName, seen.EntryState));
        Assert.Equal(["Name"], seen.Modified ?? []);
    }

    [Fact]
    public async Task Delete_HasTheOldRowButNoEntry()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        await ExecuteAsync($"INSERT INTO [{TableName}] ([Name], [Status], [Due]) VALUES (N'gone', N'Live', '2026-01-01');", ct);
        var (host, recorder) = await StartAsync(tracking: true, ct);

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
        var (host, recorder) = await StartAsync(tracking: false, ct);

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
        var (host, recorder) = await StartAsync(tracking: true, ct);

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

    private async Task<(IHost Host, Recorder Recorder)> StartAsync(bool tracking, CancellationToken ct)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddDbContext<WidgetContext>(o => o.UseSqlServer(ConnectionString));
        builder.Services.AddSingleton<Recorder>();
        builder.Services.AddEntityChangeListener<WidgetContext>(l => l.Listen<Widget, WidgetHandler>(o =>
        {
            o.Tracking = tracking;
            o.RetryDelay = TimeSpan.FromSeconds(1);
        }));
        var host = builder.Build();
        await host.StartAsync(ct);

        // From the trigger on, a change is queued for the listener.
        var listening = await PollUntilAsync(async () => await ScalarAsync($"SELECT COUNT(*) FROM sys.triggers WHERE parent_id = OBJECT_ID(N'{TableName}');", ct) is int count and > 0, Wait, ct);
        Assert.True(listening, "The listener never put its trigger on the table.");
        return (host, host.Services.GetRequiredService<Recorder>());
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