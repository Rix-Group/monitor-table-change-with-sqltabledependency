using TableDependency.SqlClient.Base.Interfaces;
using TableDependency.SqlClient.EntityFrameworkCore.Hosting;

namespace TableDependency.SqlClient.EntityFrameworkCore.Where;

/// <summary>
/// The trigger's row filter: the caller's filter, and, when own changes are ignored, no row written by a session marked for this table.
/// The mark is set on a change's DbContext connection by <see cref="EntityChangeWorker{TContext, TEntity}"/>.
/// </summary>
internal sealed class OwnChangesFilter(ITableDependencyFilter? inner, string? ignoredListenerKey) : ITableDependencyFilter
{
    /// <summary>The <c>SESSION_CONTEXT</c> key a change's connection is marked with.</summary>
    public const string SessionKey = "SqlTableDependency.Listener";

    public string Translate()
    {
        var user = inner?.Translate();
        var own = ignoredListenerKey is null
            ? null
            : $"ISNULL(CONVERT(NVARCHAR(256), SESSION_CONTEXT(N'{SessionKey}')), N'') <> N'{ignoredListenerKey.Replace("'", "''", StringComparison.Ordinal)}'";

        return (string.IsNullOrWhiteSpace(user), own) switch
        {
            (true, null) => string.Empty,
            (true, _) => own,
            (false, null) => user!,
            (false, _) => $"({user}) AND {own}"
        };
    }
}