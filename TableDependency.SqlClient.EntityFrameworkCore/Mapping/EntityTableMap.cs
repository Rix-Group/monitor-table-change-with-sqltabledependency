using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.EntityFrameworkCore.Storage.ValueConversion;
using System.Globalization;
using System.Reflection;
using System.Text;
using TableDependency.SqlClient.Base.Utilities;

namespace TableDependency.SqlClient.EntityFrameworkCore.Mapping;

/// <summary>One mapped property: its column, the CLR type the column's value has before EF's converter, and the converter.</summary>
internal sealed record EntityColumn(IProperty Property, string Column, Type ProviderType, ValueConverter? Converter);

/// <summary>
/// Where an entity lives and how its row becomes an entity, read from the DbContext model.
/// Version 1 maps an entity to one table of its own: owned and complex types, inheritance, table splitting and constructor binding are refused when the listener starts, never guessed at.
/// </summary>
internal sealed class EntityTableMap<TEntity> where TEntity : class
{
    private EntityTableMap(IEntityType entityType, string schema, string table, IReadOnlyList<EntityColumn> columns)
    {
        EntityType = entityType;
        Schema = schema;
        Table = table;
        Columns = columns;
    }

    public IEntityType EntityType { get; }
    public string Schema { get; }
    public string Table { get; }
    public IReadOnlyList<EntityColumn> Columns { get; }

    /// <summary>The value the own-changes filter compares with the session's mark: the table, so a handler's saves to other listened tables are still heard.</summary>
    public string ListenerKey => $"{Schema}.{Table}";

    /// <summary>Reads the map from <paramref name="model"/>, or throws <see cref="InvalidOperationException"/> naming what v1 can't listen to.</summary>
    public static EntityTableMap<TEntity> From(IModel model)
    {
        var entityType = model.FindEntityType(typeof(TEntity))
            ?? throw Refuse("is not an entity type in the DbContext model");

        if (entityType.IsOwned())
            throw Refuse("is an owned type; listen to its owner instead");

        if (entityType.BaseType is not null || entityType.GetDerivedTypes().Any())
            throw Refuse("takes part in inheritance, which isn't supported yet");

        if (entityType.GetComplexProperties().Any())
            throw Refuse("has complex properties, which aren't supported yet");

        var table = entityType.GetTableName() ?? throw Refuse("is not mapped to a table");
        var schema = entityType.GetSchema() ?? "dbo";

        if (model.GetEntityTypes().Any(other => other != entityType && other.GetTableName() == table && (other.GetSchema() ?? "dbo") == schema))
            throw Refuse($"shares table {schema}.{table} with another entity type (table splitting), which isn't supported yet");

        if (!entityType.GetDeclaredTriggers().Any())
            throw Refuse($"has no trigger declared on {schema}.{table}. The listener puts a trigger on it, and SQL Server then refuses EF's OUTPUT clause, so saves fail: call HasTableDependencyTrigger() on the entity in OnModelCreating");

        if (typeof(TEntity).GetConstructor(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic, Type.EmptyTypes) is null)
            throw Refuse("has no parameterless constructor, which materialising a changed row needs");

        var storeObject = StoreObjectIdentifier.Table(table, entityType.GetSchema());
        List<EntityColumn> columns = [];

        foreach (var property in entityType.GetProperties())
        {
            var column = property.GetColumnName(storeObject) ?? throw Refuse($"property {property.Name} has no column in {schema}.{table}");
            var mapping = property.GetRelationalTypeMapping();
            var converter = property.GetValueConverter() ?? mapping.Converter;
            columns.Add(new EntityColumn(property, column, converter?.ProviderClrType ?? mapping.ClrType, converter));
        }

        return new EntityTableMap<TEntity>(entityType, schema, table, columns);
    }

    /// <summary>
    /// Builds a detached entity from a row's column bodies, through each property's converter, and returns every property's value by name, shadow properties included.
    /// A column missing from the notification leaves its property at the entity's default.
    /// </summary>
    public (TEntity Entity, Dictionary<string, object?> Values) Materialize(IReadOnlyDictionary<string, byte[]?> row, Encoding encoding, CultureInfo culture)
    {
        var entity = (TEntity)Activator.CreateInstance(typeof(TEntity), nonPublic: true)!;
        Dictionary<string, object?> values = new(StringComparer.Ordinal);

        foreach (var column in Columns)
        {
            if (!row.TryGetValue(column.Column, out var body))
                continue;

            var stored = ColumnValueDecoder.Decode(column.ProviderType, body, encoding, culture) ?? EmptyValue(column);
            var value = stored is null || column.Converter is null ? stored : column.Converter.ConvertFromProvider(stored);
            values[column.Property.Name] = value;

            // A null is set too, so a property initializer doesn't stand in for the column's NULL.
            if ((value is not null || column.Property.IsNullable) && !column.Property.IsShadowProperty())
                Set(entity, column.Property, value);
        }

        return (entity, values);
    }

    /// <summary>The properties whose values differ, compared as EF compares them for change detection.</summary>
    public IReadOnlyList<IProperty> Modified(IReadOnlyDictionary<string, object?> before, IReadOnlyDictionary<string, object?> after)
        => [.. Columns
            .Select(c => c.Property)
            .Where(p => !p.GetValueComparer().Equals(before.GetValueOrDefault(p.Name), after.GetValueOrDefault(p.Name)))];

    /// <summary>
    /// The trigger sends NULL and an empty value alike as an empty body, so a NOT NULL column's empty body is its empty value: <c>''</c> or <c>0x</c>.
    /// Null for a nullable column, where NULL is the likelier reading.
    /// </summary>
    private static object? EmptyValue(EntityColumn column)
        => column.Property.IsNullable ? null
            : column.ProviderType == typeof(string) ? string.Empty
            : column.ProviderType == typeof(byte[]) ? Array.Empty<byte>()
            : null;

    /// <summary>Sets the property's backing field when it has one, as EF's default access mode does, otherwise the property.</summary>
    private static void Set(TEntity entity, IProperty property, object? value)
    {
        if (property.FieldInfo is { } field)
            field.SetValue(entity, value);
        else
            property.PropertyInfo?.SetValue(entity, value);
    }

    private static InvalidOperationException Refuse(string reason) => new($"{typeof(TEntity).Name} can't be listened to: it {reason}.");
}