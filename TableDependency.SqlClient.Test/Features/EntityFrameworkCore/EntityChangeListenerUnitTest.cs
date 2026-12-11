using System.Globalization;
using System.Text;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using TableDependency.SqlClient.EntityFrameworkCore.Changes;
using TableDependency.SqlClient.Base.Interfaces;
using TableDependency.SqlClient.Base.Utilities;
using TableDependency.SqlClient.EntityFrameworkCore.Extensions;
using TableDependency.SqlClient.EntityFrameworkCore.Mapping;
using TableDependency.SqlClient.EntityFrameworkCore.Where;

namespace TableDependency.SqlClient.Test.Features.EntityFrameworkCore;

// The EF Core layer's pure parts: the model map, the trigger filter and the column decoder, without a database.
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

    private static Microsoft.EntityFrameworkCore.Metadata.IModel Model(Action<ModelBuilder> build)
    {
        using var context = new Ctx(build);
        return context.Model;
    }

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

    [Theory]
    [InlineData(null, null, "")]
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

    [Theory]
    [InlineData(typeof(int), "42", 42)]
    [InlineData(typeof(bool), "1", true)]
    [InlineData(typeof(string), "text", "text")]
    [InlineData(typeof(long?), "7", 7L)]
    public void Decode_TextColumns_ParseAsTheirType(Type type, string text, object expected)
    {
        // ARRANGE
        var body = Encoding.Unicode.GetBytes(text);

        // ACT
        var value = ColumnValueDecoder.Decode(type, body, Encoding.Unicode, CultureInfo.InvariantCulture);

        // ASSERT
        Assert.Equal(expected, value);
    }

    [Fact]
    public void Decode_DatesGuidsAndBinary_KeepTheirValues()
    {
        // ARRANGE
        var guid = Guid.NewGuid();
        byte[] raw = [1, 2, 3];

        // ACT
        var date = ColumnValueDecoder.Decode(typeof(DateOnly), Encoding.Unicode.GetBytes("2026-12-11"), Encoding.Unicode, CultureInfo.InvariantCulture);
        var parsedGuid = ColumnValueDecoder.Decode(typeof(Guid), Encoding.Unicode.GetBytes(guid.ToString()), Encoding.Unicode, CultureInfo.InvariantCulture);
        var binary = ColumnValueDecoder.Decode(typeof(byte[]), raw, Encoding.Unicode, CultureInfo.InvariantCulture);
        var empty = ColumnValueDecoder.Decode(typeof(int), [], Encoding.Unicode, CultureInfo.InvariantCulture);

        // ASSERT
        Assert.Equal((new DateOnly(2026, 12, 11), guid, raw, (object?)null), (date, parsedGuid, binary, empty));
    }

    [Fact]
    public void Materialize_EmptyBodies_AreNullOnNullableColumnsAndEmptyOnNotNullOnes()
    {
        // ARRANGE
        var map = EntityTableMap<Defaults>.From(Model(b => b.Entity<Defaults>().HasTableDependencyTrigger()));
        Dictionary<string, byte[]?> row = new() { ["Id"] = Encoding.Unicode.GetBytes("1"), ["Note"] = [], ["Code"] = [] };

        // ACT
        var (entity, values) = map.Materialize(row, Encoding.Unicode, CultureInfo.InvariantCulture);

        // ASSERT
        Assert.Equal((null, "", null, ""), (entity.Note, entity.Code, values["Note"], values["Code"]));
    }

    private sealed class NoopHandler : IEntityChangeHandler<Plain>
    {
        public Task HandleAsync(EntityChange<Plain> change, CancellationToken ct) => Task.CompletedTask;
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
}