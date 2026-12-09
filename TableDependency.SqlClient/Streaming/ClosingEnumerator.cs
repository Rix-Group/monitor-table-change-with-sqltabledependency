using System;
using System.Collections.Generic;
using System.Threading.Tasks;

namespace TableDependency.SqlClient.Streaming;

/// <summary>Runs <paramref name="close"/> however the enumerator is disposed, including before it was ever advanced.</summary>
internal sealed class ClosingEnumerator<TItem>(IAsyncEnumerator<TItem> inner, Action close) : IAsyncEnumerator<TItem>
{
    public TItem Current => inner.Current;

    public ValueTask<bool> MoveNextAsync() => inner.MoveNextAsync();

    public async ValueTask DisposeAsync()
    {
        try
        {
            await inner.DisposeAsync();
        }
        finally
        {
            close();
        }
    }
}