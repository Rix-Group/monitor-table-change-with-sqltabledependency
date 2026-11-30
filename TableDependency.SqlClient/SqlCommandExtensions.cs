#region License

// TableDependency, SqlTableDependency
// Copyright (c) 2015-2020 Christian Del Bianco. All rights reserved.
//
// Permission is hereby granted, free of charge, to any person
// obtaining a copy of this software and associated documentation
// files (the "Software"), to deal in the Software without
// restriction, including without limitation the rights to use,
// copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the
// Software is furnished to do so, subject to the following
// conditions:
//
// The above copyright notice and this permission notice shall be
// included in all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND,
// EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES
// OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND
// NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT
// HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY,
// WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
// FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR
// OTHER DEALINGS IN THE SOFTWARE.

#endregion

using Microsoft.Data.SqlClient;
using System;
using System.Threading;
using System.Threading.Tasks;

namespace TableDependency.SqlClient;

internal static class SqlCommandExtensions
{
    // How long a cancelled receive may take to acknowledge its attention before the cancel is treated as lost.
    private static readonly TimeSpan ReceiveCancelGrace = TimeSpan.FromSeconds(2);

    extension(SqlCommand sqlCommand)
    {
        // SqlClient (8.0) loses a cancel that lands while the request packet is still being written: the state object is marked cancelled,
        // but no attention is sent because nothing is pending yet, and both latches make every later Cancel a no-op. The WAITFOR then sits
        // out its whole TIMEOUT, and StopAsync with it. When the attention has not taken effect within the grace, close the command's
        // connection: that is the only thing left that ends the request. It is cleared from the pool first so the session is never reused
        // mid-WAITFOR.
        public async Task<SqlDataReader> ExecuteCancellableReceiveAsync(CancellationToken ct)
        {
            // The command gets its own token, unhooked from the stop once the receive has returned: SqlClient's registration can outlive
            // the returned reader, and a stop reaching it then would send an attention into the read or the commit and roll back a batch
            // that was dispatched, delivering it twice.
            using var commandCts = new CancellationTokenSource();
            using var forwardStop = ct.UnsafeRegister(static state => ((CancellationTokenSource)state!).Cancel(), commandCts);
            var execute = sqlCommand.ExecuteReaderAsync(commandCts.Token);
            try
            {
                var sqlDataReader = await execute.WaitAsync(ct);
                await forwardStop.DisposeAsync();
                return sqlDataReader;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                var completedInGrace = execute.IsCompleted || await Task.WhenAny(execute, Task.Delay(ReceiveCancelGrace, CancellationToken.None)) == execute;

                // A receive that came back anyway is handed to the caller: the server has already taken its rows off the queue, so they must be read.
                if (completedInGrace && execute.IsCompletedSuccessfully)
                    return await execute;

                if (!completedInGrace && sqlCommand.Connection is { } sqlConnection)
                {
                    SqlConnection.ClearPool(sqlConnection);
                    await sqlConnection.CloseAsync();
                }

                // The cancelled receive is still observed; its fault is the requested cancel.
                try
                {
                    await (await execute).DisposeAsync();
                }
                catch (Exception exception) when (exception is SqlException or InvalidOperationException or OperationCanceledException)
                {
                }

                throw;
            }
        }
    }
}