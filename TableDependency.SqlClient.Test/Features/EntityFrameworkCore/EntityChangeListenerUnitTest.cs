using System.Globalization;
using System.Text;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using TableDependency.SqlClient.Base.Interfaces;
using TableDependency.SqlClient.EntityFrameworkCore.Changes;
using TableDependency.SqlClient.EntityFrameworkCore.Extensions;
using TableDependency.SqlClient.EntityFrameworkCore.Hosting;
using TableDependency.SqlClient.EntityFrameworkCore.Mapping;
using TableDependency.SqlClient.EntityFrameworkCore.Where;

namespace TableDependency.SqlClient.Test.Features.EntityFrameworkCore;

// The EF Core layer's pure parts: the model map, materialising a row, the trigger filter and registration, without a database.
public sealed class EntityChangeListenerUnitTest
{
    public sealed class Plain
    {
        public int Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    public sealed class Defaults
    {
        public int Id { get; set; }
        public string? Note { get; set; } = "initial";
        public string Code { get; set; } = "initial";
        public byte[] Data { get; set; } = [9];
    }

    public enum Colour
    {
        Red,
        Blue
    }

    public sealed class Rich
    {
        private string _secret = string.Empty;

        public int Id { get; set; }
        public Colour Colour { get; set; }
        public int? Count { get; set; } = 5;
        public byte[]? Blob { get; set; }
        public string Secret => _secret;
        public ulong Version { get; set; }
    }

    public sealed class Holder
    {
        public int Id { get; set; }
        public Address Address { get; set; } = new();
    }

    public sealed class Address
    {
        public string Street { get; set; } = string.Empty;
    }

    public class Animal
    {
        public int Id { get; set; }
    }

    public sealed class Dog : Animal;

    public sealed class Shipment
    {
        public int Id { get; set; }
        public Size Size { get; set; } = new();
    }

    public sealed class Size
    {
        public int Width { get; set; }
    }

    public sealed class Bound(int id)
    {
        public int Id { get; } = id;
    }

    public sealed class Parent
    {
        public int Id { get; set; }
    }

    public sealed class Child
    {
        public int Id { get; set; }
    }

    public sealed class Ctx(Action<ModelBuilder> build) : DbContext
    {
        protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
            => optionsBuilder.UseSqlServer("Server=unused").ReplaceService<Microsoft.EntityFrameworkCore.Infrastructure.IModelCacheKeyFactory, NoCache>();

        protected override void OnModelCreating(ModelBuilder modelBuilder) => build(modelBuilder);
    }

    // Each test builds its own model, so none may be cached across contexts.
    public sealed class NoCache : Microsoft.EntityFrameworkCore.Infrastructure.IModelCacheKeyFactory
    {
        public object Create(DbContext context, bool designTime) => new object();
    }

    private sealed class SqlFilter(string sql) : ITableDependencyFilter
    {
        public string Translate() => sql;
    }

    private sealed class NoopHandler : IEntityChangeHandler<Plain>
    {
        public Task HandleAsync(EntityChange<Plain> change, CancellationToken ct) => Task.CompletedTask;
    }

    private sealed class OtherHandler : IEntityChangeHandler<Plain>
    {
        public Task HandleAsync(EntityChange<Plain> change, CancellationToken ct) => Task.CompletedTask;
    }

    private static Microsoft.EntityFrameworkCore.Metadata.IModel Model(Action<ModelBuilder> build)
    {
        using var context = new Ctx(build);
        return context.Model;
    }

    private static byte[] Text(string text) => Encoding.Unicode.GetBytes(text);

    private static EntityTableMap<Rich> RichMap() => EntityTableMap<Rich>.From(Model(b => b.Entity<Rich>(e =>
    {
        e.HasTableDependencyTrigger();
        e.Property(r => r.Colour).HasConversion<string>();
        e.Property(r => r.Secret);
        e.Property(r => r.Version).IsRowVersion();
        e.Property<string>("Note");
    })));

    [Fact]
    public void Map_DeclaredTrigger_ReadsSchemaTableAndColumns()
    {
        // ARRANGE
        var model = Model(b => b.Entity<Plain>(e => e.ToTable("Plains", "sales").HasTableDependencyTrigger().Property(p => p.Name).HasColumnName("PlainName")));

        // ACT
        var map = EntityTableMap<Plain>.From(model);

        // ASSERT
        Assert.Equal(("sales", "Plains", "sales.Plains"), (map.Schema, map.Table, map.ListenerKey));
        Assert.Equal(["Id", "PlainName"], map.Columns.Select(c => c.Column).Order());
    }

    [Fact]
    public void Map_NoSchema_DefaultsToDbo()
    {
        // ARRANGE
        var model = Model(b => b.Entity<Plain>(e => e.ToTable("Plains").HasTableDependencyTrigger()));

        // ACT
        var map = EntityTableMap<Plain>.From(model);

        // ASSERT
        Assert.Equal(("dbo", "dbo.Plains"), (map.Schema, map.ListenerKey));
    }

    [Fact]
    public void Map_NoDeclaredTrigger_IsRefused()
    {
        // ARRANGE
        var model = Model(b => b.Entity<Plain>());

        // ACT
        var refused = Assert.Throws<InvalidOperationException>(() => EntityTableMap<Plain>.From(model));

        // ASSERT
        Assert.Contains("HasTableDependencyTrigger", refused.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Map_TableSharedWithAnotherEntity_IsRefused()
    {
        // ARRANGE
        var model = Model(b =>
        {
            b.Entity<Parent>(e => e.ToTable("Shared").HasTableDependencyTrigger());
            b.Entity<Child>(e => e.ToTable("Shared").HasOne<Parent>().WithOne().HasForeignKey<Child>(c => c.Id));
        });

        // ACT
        var refused = Assert.Throws<InvalidOperationException>(() => EntityTableMap<Parent>.From(model));

        // ASSERT
        Assert.Contains("table splitting", refused.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Map_UnknownEntity_IsRefused()
    {
        // ARRANGE
        var model = Model(b => b.Entity<Plain>().HasTableDependencyTrigger());

        // ACT
        var refused = Assert.Throws<InvalidOperationException>(() => EntityTableMap<Parent>.From(model));

        // ASSERT
        Assert.Contains("not an entity type", refused.Message, StringComparison.Ordinal);
    }

    public static TheoryData<string, string> Refusals() => new()
    {
        { "owned", "owned type" },
        { "inheritance", "inheritance" },
        { "complex", "complex properties" },
        { "view", "not mapped to a table" },
        { "constructor", "parameterless constructor" }
    };

    [Theory]
    [MemberData(nameof(Refusals))]
    public void Map_UnsupportedShapes_AreRefusedWithTheReason(string shape, string reason)
    {
        // ARRANGE
        var model = Model(b =>
        {
            switch (shape)
            {
                case "owned": b.Entity<Holder>(e => { e.HasTableDependencyTrigger(); e.OwnsOne(h => h.Address); }); break;
                case "inheritance": b.Entity<Animal>().HasTableDependencyTrigger(); b.Entity<Dog>(); break;
                case "complex": b.Entity<Shipment>(e => { e.HasTableDependencyTrigger(); e.ComplexProperty(x => x.Size); }); break;
                case "view": b.Entity<Plain>().ToTable((string?)null).ToView("PlainView"); break;
                case "constructor": b.Entity<Bound>(e => { e.HasTableDependencyTrigger(); e.Property(x => x.Id); }); break;
            }
        });

        // ACT
        var refused = Assert.Throws<InvalidOperationException>(() => shape switch
        {
            "owned" => (object)EntityTableMap<Address>.From(model),
            "inheritance" => EntityTableMap<Animal>.From(model),
            "complex" => EntityTableMap<Shipment>.From(model),
            "view" => EntityTableMap<Plain>.From(model),
            _ => EntityTableMap<Bound>.From(model)
        });

        // ASSERT
        Assert.Contains(reason, refused.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Map_ConvertedProperties_DecodeAsTheirProviderType()
    {
        // ARRANGE
        var map = RichMap();

        // ACT
        var providers = map.Columns.ToDictionary(c => c.Property.Name, c => c.ProviderType);

        // ASSERT
        Assert.Equal((typeof(string), typeof(byte[]), typeof(int)), (providers["Colour"], providers["Version"], providers["Id"]));
    }

    [Fact]
    public void Materialize_AppliesConvertersBackingFieldsAndShadowValues()
    {
        // ARRANGE
        var map = RichMap();
        Dictionary<string, byte[]?> row = new()
        {
            ["Id"] = Text("3"),
            ["Colour"] = Text("Blue"),
            ["Count"] = Text("9"),
            ["Secret"] = Text("hidden"),
            ["Version"] = [0, 0, 0, 0, 0, 0, 1, 2],
            ["Note"] = Text("shadow")
        };

        // ACT
        var (entity, values) = map.Materialize(row, Encoding.Unicode, CultureInfo.InvariantCulture);

        // ASSERT
        Assert.Equal((3, Colour.Blue, (int?)9, "hidden", 258UL), (entity.Id, entity.Colour, entity.Count, entity.Secret, entity.Version));
        Assert.Equal("shadow", values["Note"]);
    }

    [Fact]
    public void Materialize_EmptyBodies_AreNullOnNullableColumnsAndEmptyOnNotNullOnes()
    {
        // ARRANGE
        var map = EntityTableMap<Defaults>.From(Model(b => b.Entity<Defaults>(e => { e.HasTableDependencyTrigger(); e.Property(d => d.Data).IsRequired(); })));
        Dictionary<string, byte[]?> row = new() { ["Id"] = Text("1"), ["Note"] = [], ["Code"] = [], ["Data"] = [] };

        // ACT
        var (entity, values) = map.Materialize(row, Encoding.Unicode, CultureInfo.InvariantCulture);

        // ASSERT
        Assert.Equal((null, "", null, ""), (entity.Note, entity.Code, values["Note"], values["Code"]));
        Assert.Empty(entity.Data);
    }

    [Fact]
    public void Materialize_NullColumn_OverridesTheInitializer()
    {
        // ARRANGE
        var map = RichMap();
        Dictionary<string, byte[]?> row = new() { ["Id"] = Text("1"), ["Count"] = null };

        // ACT
        var (entity, values) = map.Materialize(row, Encoding.Unicode, CultureInfo.InvariantCulture);

        // ASSERT
        Assert.Equal(((int?)null, true, (object?)null), (entity.Count, values.ContainsKey("Count"), values["Count"]));
    }

    [Fact]
    public void Materialize_ColumnMissingFromTheNotification_KeepsTheDefaultAndHasNoValue()
    {
        // ARRANGE
        var map = RichMap();
        Dictionary<string, byte[]?> row = new() { ["Id"] = Text("1") };

        // ACT
        var (entity, values) = map.Materialize(row, Encoding.Unicode, CultureInfo.InvariantCulture);

        // ASSERT
        Assert.Equal(((int?)5, false), (entity.Count, values.ContainsKey("Count")));
    }

    [Fact]
    public void Modified_ComparesWithEachPropertysValueComparer()
    {
        // ARRANGE
        var map = RichMap();
        Dictionary<string, object?> before = new() { ["Id"] = 1, ["Blob"] = new byte[] { 1, 2 }, ["Count"] = null, ["Colour"] = Colour.Red };
        Dictionary<string, object?> after = new() { ["Id"] = 1, ["Blob"] = new byte[] { 1, 2 }, ["Count"] = 7, ["Colour"] = Colour.Blue };

        // ACT
        var modified = map.Modified(before, after).Select(p => p.Name).Order();

        // ASSERT
        Assert.Equal(["Colour", "Count"], modified);
    }

    [Theory]
    [InlineData(null, null, "")]
    [InlineData("  ", null, "")]
    [InlineData("[Name] = 'x'", null, "[Name] = 'x'")]
    [InlineData(null, "dbo.T", "ISNULL(CONVERT(NVARCHAR(256), SESSION_CONTEXT(N'SqlTableDependency.Listener')), N'') <> N'dbo.T'")]
    [InlineData("[Name] = 'x'", "dbo.O'Brien", "([Name] = 'x') AND ISNULL(CONVERT(NVARCHAR(256), SESSION_CONTEXT(N'SqlTableDependency.Listener')), N'') <> N'dbo.O''Brien'")]
    public void Filter_CombinesTheCallersFilterWithTheOwnChangesMark(string? user, string? key, string expected)
    {
        // ARRANGE
        var filter = new OwnChangesFilter(user is null ? null : new SqlFilter(user), key);

        // ACT
        var sql = filter.Translate();

        // ASSERT
        Assert.Equal(expected, sql);
    }

    [Fact]
    public void Listen_RegistersTheHandlerScopedOneWorkerAndTheHealth()
    {
        // ARRANGE
        var services = new ServiceCollection();

        // ACT
        services.AddEntityChangeListener<Ctx>(l => l.Listen<Plain, NoopHandler>());

        // ASSERT
        Assert.Equal(ServiceLifetime.Scoped, Assert.Single(services, d => d.ServiceType == typeof(IEntityChangeHandler<Plain>)).Lifetime);
        Assert.Single(services, d => d.ServiceType == typeof(IHostedService));
        Assert.Single(services, d => d.ServiceType == typeof(EntityChangeListenerHealth<Plain>));
    }

    [Fact]
    public void Listen_SameEntityTwice_IsRefused()
    {
        // ARRANGE
        var services = new ServiceCollection();

        // ACT
        var refused = Assert.Throws<InvalidOperationException>(() => services.AddEntityChangeListener<Ctx>(l => l.Listen<Plain, NoopHandler>().Listen<Plain, NoopHandler>()));

        // ASSERT
        Assert.Contains("already listened", refused.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Listen_SameEntityInASecondCall_IsRefused()
    {
        // ARRANGE
        var services = new ServiceCollection();
        services.AddEntityChangeListener<Ctx>(l => l.Listen<Plain, NoopHandler>());

        // ACT
        var refused = Assert.Throws<InvalidOperationException>(() => services.AddEntityChangeListener<Ctx>(l => l.Listen<Plain, OtherHandler>()));

        // ASSERT
        Assert.Contains("IEntityChangeHandler<Plain>", refused.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void AddEntityChangeListener_NullConfigure_Throws()
    {
        // ARRANGE
        var services = new ServiceCollection();

        // ACT
        var thrown = Assert.Throws<ArgumentNullException>(() => services.AddEntityChangeListener<Ctx>(null!));

        // ASSERT
        Assert.Equal("configure", thrown.ParamName);
    }

    [Fact]
    public void HasTableDependencyTrigger_NullBuilder_Throws()
    {
        // ARRANGE
        Microsoft.EntityFrameworkCore.Metadata.Builders.EntityTypeBuilder<Plain> builder = null!;

        // ACT
        var thrown = Assert.Throws<ArgumentNullException>(() => builder.HasTableDependencyTrigger());

        // ASSERT
        Assert.Equal("builder", thrown.ParamName);
    }
}