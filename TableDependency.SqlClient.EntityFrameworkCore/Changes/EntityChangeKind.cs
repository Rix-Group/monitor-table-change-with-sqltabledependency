namespace TableDependency.SqlClient.EntityFrameworkCore.Changes;

/// <summary>What happened to the row, named as <see cref="Microsoft.EntityFrameworkCore.EntityState"/> names it. It describes the database's change, not the tracked entry's state.</summary>
public enum EntityChangeKind
{
    Added,
    Modified,
    Deleted
}