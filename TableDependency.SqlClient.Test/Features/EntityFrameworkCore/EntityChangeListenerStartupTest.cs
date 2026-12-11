using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using TableDependency.SqlClient.EntityFrameworkCore.Changes;
using TableDependency.SqlClient.EntityFrameworkCore.Extensions;
using TableDependency.SqlClient.EntityFrameworkCore.Hosting;

namespace TableDependency.SqlClient.Test.Features.EntityFrameworkCore;

// The checks that fail the host's start, not a background retry, when an entity can't be listened to; no database needed.
public sealed class EntityChangeListenerStartupTest
{
    // Unreachable on purpose: a start that gets past the checks only probes it in the background.
    private const string Unreachable = "Server=127.0.0.1,1;Connect Timeout=1;Encrypt=false";

    public sealed class Item
    {
        public int Id { get; set; }
    }

    public sealed class TriggerContext(DbContextOptions<TriggerContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder) => modelBuilder.Entity<Item>().HasTableDependencyTrigger();
    }

    public sealed class NoTriggerContext(DbContextOptions<NoTriggerContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder) => modelBuilder.Entity<Item>();
    }

    private sealed class ItemHandler : IEntityChangeHandler<Item>
    {
        public Task HandleAsync(EntityChange<Item> change, CancellationToken ct) => Task.CompletedTask;
    }

    private static IHost Build(Action<IServiceCollection> register)
    {
        var builder = Host.CreateApplicationBuilder();
        register(builder.Services);
        return builder.Build();
    }

    private static async Task<Exception?> StartAsync(IHost host)
    {
        var thrown = await Record.ExceptionAsync(() => host.StartAsync(TestContext.Current.CancellationToken));
        await host.StopAsync(CancellationToken.None);
        host.Dispose();
        return thrown;
    }

    [Fact]
    public async Task Start_NoDeclaredTrigger_FailsTheHostsStart()
    {
        // ARRANGE
        var host = Build(s => s
            .AddDbContext<NoTriggerContext>(o => o.UseSqlServer(Unreachable))
            .AddEntityChangeListener<NoTriggerContext>(l => l.Listen<Item, ItemHandler>()));

        // ACT
        var thrown = await StartAsync(host);

        // ASSERT
        Assert.Contains("HasTableDependencyTrigger", Assert.IsType<InvalidOperationException>(thrown).Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Start_ContextNotRegistered_FailsTheHostsStart()
    {
        // ARRANGE
        var host = Build(s => s.AddEntityChangeListener<TriggerContext>(l => l.Listen<Item, ItemHandler>()));

        // ACT
        var thrown = await StartAsync(host);

        // ASSERT
        Assert.Contains("AddDbContext or AddDbContextFactory", Assert.IsType<InvalidOperationException>(thrown).Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Start_ContextWithoutAConnectionString_FailsTheHostsStart()
    {
        // ARRANGE
        var host = Build(s => s
            .AddDbContext<TriggerContext>(o => o.UseSqlServer())
            .AddEntityChangeListener<TriggerContext>(l => l.Listen<Item, ItemHandler>()));

        // ACT
        var thrown = await StartAsync(host);

        // ASSERT
        Assert.Contains("no connection string", Assert.IsType<InvalidOperationException>(thrown).Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Start_HandlerRegistrationRemoved_FailsTheHostsStart()
    {
        // ARRANGE
        var host = Build(s =>
        {
            s.AddDbContext<TriggerContext>(o => o.UseSqlServer(Unreachable))
             .AddEntityChangeListener<TriggerContext>(l => l.Listen<Item, ItemHandler>());
            s.RemoveAll<IEntityChangeHandler<Item>>();
        });

        // ACT
        var thrown = await StartAsync(host);

        // ASSERT
        Assert.Contains("No IEntityChangeHandler<Item>", Assert.IsType<InvalidOperationException>(thrown).Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Start_ContextFromAFactoryOrTheScope_PassesTheChecksAndAppliesRetryDelay(bool factory)
    {
        // ARRANGE
        var host = Build(s =>
        {
            if (factory)
                s.AddDbContextFactory<TriggerContext>(o => o.UseSqlServer(Unreachable));
            else
                s.AddDbContext<TriggerContext>(o => o.UseSqlServer(Unreachable));
            s.AddEntityChangeListener<TriggerContext>(l => l.Listen<Item, ItemHandler>(o => o.RetryDelay = TimeSpan.FromSeconds(7)));
        });
        var worker = Assert.IsType<EntityChangeWorker<TriggerContext, Item>>(Assert.Single(host.Services.GetServices<IHostedService>()));

        // ACT
        var thrown = await Record.ExceptionAsync(() => host.StartAsync(TestContext.Current.CancellationToken));
        var delay = worker.Delay;
        await host.StopAsync(CancellationToken.None);
        host.Dispose();

        // ASSERT
        Assert.Equal((null, TimeSpan.FromSeconds(7)), (thrown, delay));
    }

    [Fact]
    public void Target_ReadBeforeTheWorkerStarts_Throws()
    {
        // ARRANGE
        var target = new EntityListenerTarget<TriggerContext, Item>(new ServiceCollection().BuildServiceProvider());

        // ACT
        var thrown = Assert.Throws<InvalidOperationException>(() => target.Map);

        // ASSERT
        Assert.Contains("when the worker starts", thrown.Message, StringComparison.Ordinal);
    }
}