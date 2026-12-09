using Microsoft.Data.SqlClient;

using TableDependency.SqlClient.Hosting;

namespace TableDependency.SqlClient.Test.Features.Hosting;

public class SqlConnectionProbeTest
{
    [Fact]
    public async Task ThrowIfOfflineAsync_UnreachableServer_ThrowsTheConnectionError()
    {
        // ARRANGE
        var probe = new SqlConnectionProbe("Server=127.0.0.1,1;Connect Timeout=1;Encrypt=False;ConnectRetryCount=0");

        // ACT
        var error = await Record.ExceptionAsync(() => probe.ThrowIfOfflineAsync(TestContext.Current.CancellationToken));

        // ASSERT
        Assert.IsType<SqlException>(error);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    public void Ctor_EmptyConnectionString_Throws(string connectionString)
    {
        // ARRANGE / ACT
        var error = Record.Exception(() => new SqlConnectionProbe(connectionString));

        // ASSERT
        Assert.IsType<ArgumentException>(error);
    }
}