using System;
using System.Threading;
using System.Threading.Tasks;
using TableDependency.SqlClient.Base.Enums;
using TableDependency.SqlClient.Base.EventArgs;
using TableDependency.SqlClient.Base.Interfaces;

namespace TableDependency.SqlClient.Streaming;

/// <summary>Hooks a stream onto a listener: chains <see cref="ITableDependency{T}.OnChangedAsync"/> and reports the listener stopping.</summary>
internal sealed class ChangeSubscription<T> where T : class, new()
{
    private readonly ITableDependency<T> _tableDependency;
    private readonly Func<RecordChangedEventArgs<T>, Task>? _previous;
    private readonly Func<RecordChangedEventArgs<T>, Task> _handler;
    private readonly Action _onStopped;
    private int _detached;

    public ChangeSubscription(ITableDependency<T> tableDependency, Func<RecordChangedEventArgs<T>, Task> onChanged, Action onStopped)
    {
        _tableDependency = tableDependency;
        _previous = tableDependency.OnChangedAsync;
        _onStopped = onStopped;
        _handler = async e =>
        {
            if (_previous is not null)
                await _previous(e);

            await onChanged(e);
        };

        tableDependency.OnChangedAsync = _handler;
        tableDependency.OnStatusChanged += OnStatusChanged;
    }

    private void OnStatusChanged(StatusChangedEventArgs e)
    {
        if (e.Status is TableDependencyStatus.StopDueToCancellation or TableDependencyStatus.StopDueToError or TableDependencyStatus.StopDueToProcessShutdown)
            _onStopped();
    }

    public void Detach()
    {
        if (Interlocked.Exchange(ref _detached, 1) == 1)
            return;

        _tableDependency.OnStatusChanged -= OnStatusChanged;

        // Restore only when nobody has chained on top of this stream since.
        if (_tableDependency.OnChangedAsync == _handler)
            _tableDependency.OnChangedAsync = _previous;
    }

    public static InvalidOperationException Closed() => new("The change stream was closed before the change was processed.");
}