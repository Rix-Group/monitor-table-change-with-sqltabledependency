using System;
using System.Collections.Generic;
using System.Threading;
using TableDependency.SqlClient.Base.EventArgs;
using TableDependency.SqlClient.Base.Interfaces;

namespace TableDependency.SqlClient.Streaming;

public static class TableDependencyStreamExtensions
{
    extension<T>(ITableDependency<T> tableDependency) where T : class, new()
    {
        /// <summary>
        /// Streams changes as an <see cref="IAsyncEnumerable{T}"/>. Subscribes at once, so call it before <see cref="ITableDependency{T}.StartAsync"/>; it chains any <see cref="ITableDependency{T}.OnChangedAsync"/> already set.
        /// A change is acknowledged only when the loop asks for the next one, so the listener waits for the loop body and a persisted listener commits a change only after it was processed (at-least-once).
        /// Leaving the loop early fails the change in hand, so a persisted listener rolls it back and redelivers it on the next start. The stream ends when the listener stops, fails to start or is disposed, and can be enumerated once. Several streams can share a listener; once all have closed, an unread change is refused (the listener stops) rather than committed.
        /// </summary>
        public IAsyncEnumerable<RecordChangedEventArgs<T>> ReadChangesAsync(CancellationToken ct = default)
            => new ChangeStream<T>(tableDependency, ct);

        /// <summary>
        /// Streams changes in batches of up to <paramref name="maxCount"/>, each sent once it is full or <paramref name="maxWait"/> after the batch starts collecting (<see cref="Timeout.InfiniteTimeSpan"/> for count only). Subscribes at once, so call it before <see cref="ITableDependency{T}.StartAsync"/>.
        /// Unlike <see cref="ReadChangesAsync"/>, a change is acknowledged when it is buffered, because the listener hands over one change at a time and could never fill a batch otherwise.
        /// A persisted listener therefore commits buffered changes before the batch is processed: one that is still buffered when the process dies is lost. Cancelling the token yields every buffered change before ending; leaving the loop with <c>break</c> drops them. The buffer holds at most <paramref name="maxCount"/> changes, after which the listener waits.
        /// </summary>
        public IAsyncEnumerable<IReadOnlyList<RecordChangedEventArgs<T>>> ReadChangeBatchesAsync(int maxCount, TimeSpan maxWait, CancellationToken ct = default)
            => new ChangeBatchStream<T>(tableDependency, maxCount, maxWait, ct);
    }
}