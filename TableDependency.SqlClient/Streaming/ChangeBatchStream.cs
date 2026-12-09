using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using TableDependency.SqlClient.Base.EventArgs;
using TableDependency.SqlClient.Base.Interfaces;

namespace TableDependency.SqlClient.Streaming;

/// <summary>Buffers changes and hands them out in batches bounded by count and by time since the batch's first change.</summary>
internal sealed class ChangeBatchStream<T> : IAsyncEnumerable<IReadOnlyList<RecordChangedEventArgs<T>>> where T : class, new()
{
    private readonly Channel<RecordChangedEventArgs<T>> _channel;
    private readonly ChangeSubscription<T> _subscription;
    private readonly int _maxCount;
    private readonly TimeSpan _maxWait;
    private readonly CancellationToken _ct;
    private int _enumerated;

    public ChangeBatchStream(ITableDependency<T> tableDependency, int maxCount, TimeSpan maxWait, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);
        if (maxWait != Timeout.InfiniteTimeSpan)
        {
            // CancelAfter rejects anything above uint.MaxValue - 1 ms, so fail here rather than on the first batch with a change already acknowledged.
            ArgumentOutOfRangeException.ThrowIfLessThan(maxWait, TimeSpan.Zero);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(maxWait, TimeSpan.FromMilliseconds(uint.MaxValue - 1));
        }

        _maxCount = maxCount;
        _maxWait = maxWait;
        _ct = ct;
        _channel = Channel.CreateBounded<RecordChangedEventArgs<T>>(new BoundedChannelOptions(maxCount) { SingleReader = true, FullMode = BoundedChannelFullMode.Wait });
        _subscription = new(tableDependency, HandleAsync, () => _channel.Writer.TryComplete());
    }

    private async Task HandleAsync(RecordChangedEventArgs<T> change)
    {
        try
        {
            await _channel.Writer.WriteAsync(change);
        }
        catch (ChannelClosedException)
        {
            throw ChangeSubscription<T>.Closed();
        }
    }

    public IAsyncEnumerator<IReadOnlyList<RecordChangedEventArgs<T>>> GetAsyncEnumerator(CancellationToken cancellationToken = default)
    {
        if (Interlocked.Exchange(ref _enumerated, 1) == 1)
            throw new InvalidOperationException("A change stream can be enumerated only once.");

        return new ClosingEnumerator<IReadOnlyList<RecordChangedEventArgs<T>>>(EnumerateAsync(cancellationToken), Close);
    }

    private async IAsyncEnumerator<IReadOnlyList<RecordChangedEventArgs<T>>> EnumerateAsync(CancellationToken cancellationToken)
    {
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(_ct, cancellationToken);
        var token = linked.Token;
        List<RecordChangedEventArgs<T>> batch = new(_maxCount);

        try
        {
            while (!token.IsCancellationRequested && await WaitToReadAsync(token))
            {
                // The window opens when the batch starts collecting, so an idle stream never yields an empty batch.
                using var window = CancellationTokenSource.CreateLinkedTokenSource(token);
                if (_maxWait != Timeout.InfiniteTimeSpan)
                    window.CancelAfter(_maxWait);

                while (batch.Count < _maxCount)
                {
                    if (_channel.Reader.TryRead(out var change))
                    {
                        batch.Add(change);
                        continue;
                    }

                    if (!await WaitToReadAsync(window.Token))
                        break;
                }

                if (token.IsCancellationRequested)
                    break;

                yield return batch;
                batch = new(_maxCount);
            }

            // Every buffered change was acknowledged (a persisted listener has committed it), so cancelling hands them over before ending instead of dropping them.
            if (token.IsCancellationRequested)
            {
                Close();
                while (_channel.Reader.TryRead(out var buffered))
                    batch.Add(buffered);

                foreach (var chunk in batch.Chunk(_maxCount))
                    yield return chunk;

                token.ThrowIfCancellationRequested();
            }
        }
        finally
        {
            Close();
        }
    }

    // False when the channel completed or the token was cancelled; the caller tells those apart from the token.
    private async ValueTask<bool> WaitToReadAsync(CancellationToken token)
    {
        try
        {
            return await _channel.Reader.WaitToReadAsync(token);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            return false;
        }
    }

    // Also run by the enumerator's DisposeAsync, because an iterator disposed before its first MoveNextAsync never reaches its finally.
    private void Close()
    {
        _subscription.Detach();
        _channel.Writer.TryComplete();
    }
}