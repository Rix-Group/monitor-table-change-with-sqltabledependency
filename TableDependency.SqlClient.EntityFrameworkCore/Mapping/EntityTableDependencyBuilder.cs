using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging;
using System.Dynamic;
using System.Globalization;
using TableDependency.SqlClient.Base.Interfaces;
using TableDependency.SqlClient.EntityFrameworkCore.Changes;
using TableDependency.SqlClient.EntityFrameworkCore.Extensions;
using TableDependency.SqlClient.EntityFrameworkCore.Hosting;
using TableDependency.SqlClient.EntityFrameworkCore.Where;

namespace TableDependency.SqlClient.EntityFrameworkCore.Mapping;

/// <summary>Builds the entity table's listener: every column, old values on updates (for <see cref="EntityChange{TEntity}.Original"/>), invariant culture.</summary>
internal sealed class EntityTableDependencyBuilder<TContext, TEntity>(EntityListenerTarget<TContext, TEntity> target, EntityChangeListenerOptions options) : ITableDependencyBuilder<ExpandoObject>
    where TContext : DbContext where TEntity : class
{
    public async Task<ITableDependency<ExpandoObject>> BuildAsync(ILogger? logger = null, CancellationToken ct = default)
    {
        var map = target.Map;
        var filter = new OwnChangesFilter(options.Filter, options.Tracking && options.IgnoreOwnChanges ? map.ListenerKey : null);
        var dependency = await SqlTableDependency<ExpandoObject>.CreateSqlTableDependencyAsync(
            target.ConnectionString,
            schemaName: map.Schema,
            tableName: map.Table,
            notifyOn: options.NotifyOn,
            filter: string.IsNullOrEmpty(filter.Translate()) ? null : filter,
            logger: logger,
            includeOldEntity: true,
            persistentId: options.PersistentId,
            ct: ct);
        dependency.CultureInfo = CultureInfo.InvariantCulture;
        return dependency;
    }
}