using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using TableDependency.SqlClient.Base.Enums;
using TableDependency.SqlClient.Base.EventArgs;
using TableDependency.SqlClient.Base.Interfaces;

namespace TableDependency.SqlClient.Streaming;

/// <summary>One stream's attachment to a listener, through the listener's shared <see cref="ChangeHub"/>.</summary>
internal sealed class ChangeSubscription<T> where T : class, new()
{
    private readonly ChangeHub _hub;

    internal Func<RecordChangedEventArgs<T>, Task> OnChanged { get; }

    internal Action OnStopped { get; }

    public ChangeSubscription(ITableDependency<T> tableDependency, Func<RecordChangedEventArgs<T>, Task> onChanged, Action onStopped)
    {
        OnChanged = onChanged;
        OnStopped = onStopped;
        _hub = Hubs.GetValue(tableDependency, td => new ChangeHub(td));
        _hub.Attach(this);
    }

    public void Detach() => _hub.Detach(this);

    public static InvalidOperationException Closed() => new("The change stream was closed before the change was processed.");

    private static readonly ConditionalWeakTable<ITableDependency<T>, ChangeHub> Hubs = new();

    /// <summary>
    /// Fans each change out to every open stream on one listener, so closing one stream never breaks another.
    /// Once every stream has closed and no handler of the caller's was chained, a change throws instead of being acknowledged with nobody reading it:
    /// a persisted listener rolls it back and stops, and redelivers it on the next start.
    /// </summary>
    internal sealed class ChangeHub
    {
        private readonly ITableDependency<T> _tableDependency;
        private readonly Func<RecordChangedEventArgs<T>, Task> _handler;
        private readonly object _gate = new();
        private ChangeSubscription<T>[] _subscribers = [];
        private Func<RecordChangedEventArgs<T>, Task>? _previous;

        public ChangeHub(ITableDependency<T> tableDependency)
        {
            _tableDependency = tableDependency;
            _handler = HandleAsync;
        }

        public void Attach(ChangeSubscription<T> subscription)
        {
            lock (_gate)
            {
                if (_subscribers.Length == 0)
                    _tableDependency.OnStatusChanged += OnStatusChanged;

                // Chain whatever handler is current unless it is already this hub, e.g. one the caller set after the last stream closed.
                if (_tableDependency.OnChangedAsync != _handler)
                {
                    _previous = _tableDependency.OnChangedAsync;
                    _tableDependency.OnChangedAsync = _handler;
                }

                _subscribers = [.. _subscribers, subscription];
            }
        }

        public void Detach(ChangeSubscription<T> subscription)
        {
            lock (_gate)
            {
                var index = Array.IndexOf(_subscribers, subscription);
                if (index < 0)
                    return;

                List<ChangeSubscription<T>> remaining = [.. _subscribers];
                remaining.RemoveAt(index);
                _subscribers = [.. remaining];
                if (_subscribers.Length > 0)
                    return;

                _tableDependency.OnStatusChanged -= OnStatusChanged;

                // Hand back to the caller's handler, which then receives every change; with none, the hub stays and refuses changes (see the class summary).
                if (_previous is not null && _tableDependency.OnChangedAsync == _handler)
                {
                    _tableDependency.OnChangedAsync = _previous;
                    _previous = null;
                }
            }
        }

        private async Task HandleAsync(RecordChangedEventArgs<T> change)
        {
            Func<RecordChangedEventArgs<T>, Task>? previous;
            ChangeSubscription<T>[] subscribers;
            lock (_gate)
            {
                previous = _previous;
                subscribers = _subscribers;
            }

            if (previous is null && subscribers.Length == 0)
                throw Closed();

            if (previous is not null)
                await previous(change);

            foreach (var subscriber in subscribers)
                await subscriber.OnChanged(change);
        }

        private void OnStatusChanged(StatusChangedEventArgs e)
        {
            if (e.Status is not (TableDependencyStatus.StopDueToCancellation or TableDependencyStatus.StopDueToError or TableDependencyStatus.StopDueToProcessShutdown))
                return;

            ChangeSubscription<T>[] subscribers;
            lock (_gate)
                subscribers = _subscribers;

            foreach (var subscriber in subscribers)
                subscriber.OnStopped();
        }
    }
}