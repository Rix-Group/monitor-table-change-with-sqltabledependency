using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using TableDependency.SqlClient.Base.EventArgs;
using TableDependency.SqlClient.Base.Interfaces;

namespace TableDependency.SqlClient.Streaming;

/// <summary>Hands each change to the consumer and completes the listener's dispatch only when the consumer asks for the next one.</summary>
internal sealed class ChangeStream<T> : IAsyncEnumerable<RecordChangedEventArgs<T>> where T : class, new()
{
    private sealed record Pending(RecordChangedEventArgs<T> Change)
    {
        public TaskCompletionSource Ack { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private readonly Channel<Pending> _channel = Channel.CreateUnbounded<Pending>(new() { SingleReader = true });
    private readonly ChangeSubscription<T> _subscription;
    private readonly CancellationToken _ct;
    private int _enumerated;
    private Pending? _current;

    public ChangeStream(ITableDependency<T> tableDependency, CancellationToken ct)
    {
        _ct = ct;
        _subscription = new(tableDependency, HandleAsync, () => _channel.Writer.TryComplete());
    }

    private async Task HandleAsync(RecordChangedEventArgs<T> change)
    {
        var pending = new Pending(change);
        if (!_channel.Writer.TryWrite(pending))
            throw ChangeSubscription<T>.Closed();

        await pending.Ack.Task;
    }

    public IAsyncEnumerator<RecordChangedEventArgs<T>> GetAsyncEnumerator(CancellationToken cancellationToken = default)
    {
        if (Interlocked.Exchange(ref _enumerated, 1) == 1)
            throw new System.InvalidOperationException("A change stream can be enumerated only once.");

        return new ClosingEnumerator<RecordChangedEventArgs<T>>(EnumerateAsync(cancellationToken), Close);
    }

    private async IAsyncEnumerator<RecordChangedEventArgs<T>> EnumerateAsync(CancellationToken cancellationToken)
    {
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(_ct, cancellationToken);

        try
        {
            while (await _channel.Reader.WaitToReadAsync(linked.Token))
            {
                while (_channel.Reader.TryRead(out var pending))
                {
                    _current = pending;
                    yield return pending.Change;

                    // Reached only when the consumer asks for the next change, so the body has finished with this one.
                    pending.Ack.TrySetResult();
                    _current = null;
                }
            }
        }
        finally
        {
            Close();
        }
    }

    // Also run by the enumerator's DisposeAsync, because an iterator disposed before its first MoveNextAsync never reaches its finally.
    private void Close()
    {
        _subscription.Detach();
        _channel.Writer.TryComplete();

        // A change in hand when the loop was left may not have been processed: fail it so a persisted listener rolls it back.
        Interlocked.Exchange(ref _current, null)?.Ack.TrySetException(ChangeSubscription<T>.Closed());
        while (_channel.Reader.TryRead(out var queued))
            queued.Ack.TrySetException(ChangeSubscription<T>.Closed());
    }
}