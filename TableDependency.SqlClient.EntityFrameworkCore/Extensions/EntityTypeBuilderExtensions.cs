using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;

namespace TableDependency.SqlClient.EntityFrameworkCore.Extensions;

public static class EntityTypeBuilderExtensions
{
    /// <summary>The name the declared trigger is given; only a label, since EF only needs to know the table has one.</summary>
    public const string TriggerName = "SqlTableDependency";

    /// <summary>
    /// Declares that the listener's trigger is on this entity's table.
    /// SQL Server refuses a bare <c>OUTPUT</c> clause on a table with a trigger, which EF uses to read back generated values; declaring it makes EF read them back another way.
    /// </summary>
    public static EntityTypeBuilder<TEntity> HasTableDependencyTrigger<TEntity>(this EntityTypeBuilder<TEntity> builder) where TEntity : class
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.ToTable(table => table.HasTrigger(TriggerName));
    }
}