using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;

namespace TableDependency.SqlClient.Hosting;

/// <summary>Default <see cref="ISqlServerProbe"/>: opens a fresh connection and lets any failure propagate.</summary>
public sealed class SqlConnectionProbe(string connectionString) : ISqlServerProbe
{
    private readonly string _connectionString = string.IsNullOrWhiteSpace(connectionString)
        ? throw new ArgumentException("A connection string is required.", nameof(connectionString))
        : connectionString;

    public async Task ThrowIfOfflineAsync(CancellationToken ct)
    {
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(ct);
    }
}