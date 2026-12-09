using NSubstitute;
using System.Globalization;
using TableDependency.SqlClient.Base.Enums;
using TableDependency.SqlClient.Base.EventArgs;
using TableDependency.SqlClient.Base.Interfaces;
using TableDependency.SqlClient.Streaming;

namespace TableDependency.SqlClient.Test.Features.Streaming;

public class ChangeStreamTest
{
    public sealed class StreamEntity
    {
        public int Id { get; set; }
    }

    private readonly ITableDependency<StreamEntity> _tableDependency = Substitute.For<ITableDependency<StreamEntity>>();

    private static RecordChangedEventArgs<StreamEntity> Change(int id) => new(ChangeType.Insert, new() { Id = id });

    private Task DispatchAsync(int id) => _tableDependency.OnChangedAsync!(Change(id));

    private void RaiseStatus(TableDependencyStatus status)
        => _tableDependency.OnStatusChanged += Raise.Event<Action<StatusChangedEventArgs>>(new StatusChangedEventArgs(status, "server", "database", "sender", CultureInfo.InvariantCulture));

    [Fact]
    public async Task ReadChangesAsync_AcknowledgesOnlyAfterTheLoopBodyFinishes()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var stream = _tableDependency.ReadChangesAsync(ct);
        await using var enumerator = stream.GetAsyncEnumerator(ct);

        // ACT
        var dispatch = DispatchAsync(1);
        Assert.True(await enumerator.MoveNextAsync());
        await Task.Delay(100, ct);
        var completedWhileInBody = dispatch.IsCompleted;
        var next = enumerator.MoveNextAsync();
        await dispatch.WaitAsync(TimeSpan.FromSeconds(5), ct);
        var nextPendingAfterAck = !next.IsCompleted;
        RaiseStatus(TableDependencyStatus.StopDueToCancellation);
        var moreAfterStop = await next.AsTask().WaitAsync(TimeSpan.FromSeconds(5), ct);

        // ASSERT
        Assert.False(completedWhileInBody);
        Assert.True(dispatch.IsCompletedSuccessfully);
        Assert.True(nextPendingAfterAck);
        Assert.False(moreAfterStop);
    }

    [Fact]
    public async Task ReadChangesAsync_LeavingTheLoop_FailsTheChangeInHand()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var stream = _tableDependency.ReadChangesAsync(ct);
        var dispatch = DispatchAsync(1);

        // ACT
        await foreach (var _ in stream)
            break;

        var error = await Record.ExceptionAsync(() => dispatch.WaitAsync(TimeSpan.FromSeconds(5), ct));

        // ASSERT
        Assert.IsType<InvalidOperationException>(error);
    }

    [Fact]
    public async Task ReadChangesAsync_EndsWhenTheListenerStops_AndRestoresThePreviousHandler()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        List<int> previous = [];
        Func<RecordChangedEventArgs<StreamEntity>, Task> previousHandler = e => { previous.Add(e.Entity.Id); return Task.CompletedTask; };
        _tableDependency.OnChangedAsync = previousHandler;
        var stream = _tableDependency.ReadChangesAsync(ct);
        List<int> received = [];

        // ACT
        var consume = Task.Run(async () =>
        {
            await foreach (var change in stream)
                received.Add(change.Entity.Id);
        }, ct);
        await DispatchAsync(1).WaitAsync(TimeSpan.FromSeconds(5), ct);
        RaiseStatus(TableDependencyStatus.StopDueToCancellation);
        await consume.WaitAsync(TimeSpan.FromSeconds(5), ct);

        // ASSERT
        Assert.Equal([1], received);
        Assert.Equal([1], previous);
        Assert.Same(previousHandler, _tableDependency.OnChangedAsync);
    }

    [Fact]
    public async Task ReadChangesAsync_DispatchAfterTheStreamClosed_Throws()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        _tableDependency.OnChangedAsync = null;
        var stream = _tableDependency.ReadChangesAsync(ct);
        var handler = _tableDependency.OnChangedAsync!;
        RaiseStatus(TableDependencyStatus.StopDueToError);

        // ACT
        var error = await Record.ExceptionAsync(() => handler(Change(1)));

        // ASSERT
        Assert.IsType<InvalidOperationException>(error);
        GC.KeepAlive(stream);
    }

    [Fact]
    public async Task ReadChangeBatchesAsync_FullBatch_IsYieldedWithoutWaitingForTheWindow()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var stream = _tableDependency.ReadChangeBatchesAsync(3, TimeSpan.FromMinutes(5), ct);
        await using var enumerator = stream.GetAsyncEnumerator(ct);

        // ACT
        for (var id = 1; id <= 3; id++)
            await DispatchAsync(id).WaitAsync(TimeSpan.FromSeconds(5), ct);

        var moved = await enumerator.MoveNextAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5), ct);

        // ASSERT
        Assert.True(moved);
        Assert.Equal([1, 2, 3], enumerator.Current.Select(c => c.Entity.Id));
    }

    [Fact]
    public async Task ReadChangeBatchesAsync_PartialBatch_IsYieldedWhenTheWindowCloses()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var stream = _tableDependency.ReadChangeBatchesAsync(10, TimeSpan.FromMilliseconds(200), ct);
        await using var enumerator = stream.GetAsyncEnumerator(ct);

        // ACT
        await DispatchAsync(1).WaitAsync(TimeSpan.FromSeconds(5), ct);
        await DispatchAsync(2).WaitAsync(TimeSpan.FromSeconds(5), ct);
        var moved = await enumerator.MoveNextAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5), ct);

        // ASSERT
        Assert.True(moved);
        Assert.Equal([1, 2], enumerator.Current.Select(c => c.Entity.Id));
    }

    [Fact]
    public async Task ReadChangeBatchesAsync_FullBuffer_MakesTheListenerWait()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var stream = _tableDependency.ReadChangeBatchesAsync(2, TimeSpan.FromMinutes(5), ct);
        await DispatchAsync(1).WaitAsync(TimeSpan.FromSeconds(5), ct);
        await DispatchAsync(2).WaitAsync(TimeSpan.FromSeconds(5), ct);

        // ACT
        var third = DispatchAsync(3);
        await Task.Delay(100, ct);
        var completedWhileFull = third.IsCompleted;
        await using var enumerator = stream.GetAsyncEnumerator(ct);
        await enumerator.MoveNextAsync();
        await third.WaitAsync(TimeSpan.FromSeconds(5), ct);

        // ASSERT
        Assert.False(completedWhileFull);
        Assert.True(third.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task ReadChangesAsync_EnumeratorDisposedBeforeFirstMove_ReleasesTheListener()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        _tableDependency.OnChangedAsync = null;
        var stream = _tableDependency.ReadChangesAsync(ct);
        var dispatch = DispatchAsync(1);
        var enumerator = stream.GetAsyncEnumerator(ct);

        // ACT
        await enumerator.DisposeAsync();
        var error = await Record.ExceptionAsync(() => dispatch.WaitAsync(TimeSpan.FromSeconds(5), ct));

        // ASSERT
        Assert.IsType<InvalidOperationException>(error);
        await Assert.ThrowsAsync<InvalidOperationException>(() => _tableDependency.OnChangedAsync!(Change(9)));
    }

    [Fact]
    public async Task ReadChangeBatchesAsync_EnumeratorDisposedBeforeFirstMove_ReleasesTheListener()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        _tableDependency.OnChangedAsync = null;
        var stream = _tableDependency.ReadChangeBatchesAsync(1, TimeSpan.Zero, ct);
        await DispatchAsync(1).WaitAsync(TimeSpan.FromSeconds(5), ct);
        var blocked = DispatchAsync(2);
        var enumerator = stream.GetAsyncEnumerator(ct);

        // ACT
        await enumerator.DisposeAsync();
        var error = await Record.ExceptionAsync(() => blocked.WaitAsync(TimeSpan.FromSeconds(5), ct));

        // ASSERT
        Assert.IsType<InvalidOperationException>(error);
        await Assert.ThrowsAsync<InvalidOperationException>(() => _tableDependency.OnChangedAsync!(Change(9)));
    }

    [Fact]
    public async Task ReadChangesAsync_SecondEnumeration_Throws()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var stream = _tableDependency.ReadChangesAsync(ct);
        await using var first = stream.GetAsyncEnumerator(ct);

        // ACT
        var error = Record.Exception(() => stream.GetAsyncEnumerator(ct));

        // ASSERT
        Assert.IsType<InvalidOperationException>(error);
    }

    [Fact]
    public async Task ReadChangesAsync_Cancelled_EndsTheLoopAndFailsTheChangeInHand()
    {
        // ARRANGE
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var stream = _tableDependency.ReadChangesAsync(cts.Token);
        var dispatch = DispatchAsync(1);

        // ACT
        var loopError = await Record.ExceptionAsync(async () =>
        {
            await foreach (var _ in stream)
            {
                await cts.CancelAsync();
                cts.Token.ThrowIfCancellationRequested();
            }
        });
        var dispatchError = await Record.ExceptionAsync(() => dispatch.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken));

        // ASSERT
        Assert.IsAssignableFrom<OperationCanceledException>(loopError);
        Assert.IsType<InvalidOperationException>(dispatchError);
    }

    [Fact]
    public async Task ReadChangesAsync_PreviousHandlerThrows_ChangeIsNotStreamed()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        _tableDependency.OnChangedAsync = _ => throw new FormatException("previous");
        var stream = _tableDependency.ReadChangesAsync(ct);
        await using var enumerator = stream.GetAsyncEnumerator(ct);

        // ACT
        var error = await Record.ExceptionAsync(() => DispatchAsync(1));
        var next = enumerator.MoveNextAsync();
        await Task.Delay(100, ct);
        var streamed = next.IsCompleted;
        RaiseStatus(TableDependencyStatus.StopDueToError);
        var more = await next.AsTask().WaitAsync(TimeSpan.FromSeconds(5), ct);

        // ASSERT
        Assert.IsType<FormatException>(error);
        Assert.False(streamed);
        Assert.False(more);
    }

    [Fact]
    public async Task ReadChangesAsync_HandlerSetAfterTheStream_IsNotOverwrittenWhenTheStreamCloses()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var stream = _tableDependency.ReadChangesAsync(ct);
        Func<RecordChangedEventArgs<StreamEntity>, Task> later = _ => Task.CompletedTask;
        _tableDependency.OnChangedAsync = later;

        // ACT
        RaiseStatus(TableDependencyStatus.StopDueToCancellation);
        await foreach (var _ in stream.WithCancellation(ct)) { }

        // ASSERT
        Assert.Same(later, _tableDependency.OnChangedAsync);
    }

    [Theory]
    [InlineData(TableDependencyStatus.Reconnecting, false)]
    [InlineData(TableDependencyStatus.WaitingForNotification, false)]
    [InlineData(TableDependencyStatus.StopDueToCancellation, true)]
    [InlineData(TableDependencyStatus.StopDueToError, true)]
    [InlineData(TableDependencyStatus.StopDueToProcessShutdown, true)]
    public async Task ReadChangesAsync_EndsOnlyOnAStopStatus(TableDependencyStatus status, bool ends)
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var stream = _tableDependency.ReadChangesAsync(ct);
        await using var enumerator = stream.GetAsyncEnumerator(ct);
        var next = enumerator.MoveNextAsync();

        // ACT
        RaiseStatus(status);
        await Task.Delay(100, ct);
        var ended = next.IsCompleted;
        if (!ended)
            RaiseStatus(TableDependencyStatus.StopDueToCancellation);
        await next.AsTask().WaitAsync(TimeSpan.FromSeconds(5), ct);

        // ASSERT
        Assert.Equal(ends, ended);
    }

    [Fact]
    public async Task ReadChangesAsync_ChangesArriveInOrder()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var stream = _tableDependency.ReadChangesAsync(ct);
        List<int> received = [];
        var consume = Task.Run(async () =>
        {
            await foreach (var change in stream)
                received.Add(change.Entity.Id);
        }, ct);

        // ACT
        for (var id = 1; id <= 20; id++)
            await DispatchAsync(id).WaitAsync(TimeSpan.FromSeconds(5), ct);
        RaiseStatus(TableDependencyStatus.StopDueToCancellation);
        await consume.WaitAsync(TimeSpan.FromSeconds(5), ct);

        // ASSERT
        Assert.Equal(Enumerable.Range(1, 20), received);
    }

    [Fact]
    public async Task ReadChangeBatchesAsync_ListenerStops_FlushesThePartialBatchAndEnds()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var stream = _tableDependency.ReadChangeBatchesAsync(10, TimeSpan.FromMinutes(5), ct);
        List<int[]> batches = [];

        // ACT
        await DispatchAsync(1).WaitAsync(TimeSpan.FromSeconds(5), ct);
        await DispatchAsync(2).WaitAsync(TimeSpan.FromSeconds(5), ct);
        RaiseStatus(TableDependencyStatus.StopDueToCancellation);
        await foreach (var batch in stream.WithCancellation(ct))
            batches.Add([.. batch.Select(c => c.Entity.Id)]);

        // ASSERT
        Assert.Equal([[1, 2]], batches);
    }

    [Fact]
    public async Task ReadChangeBatchesAsync_ZeroWait_YieldsWhatIsBuffered()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var stream = _tableDependency.ReadChangeBatchesAsync(10, TimeSpan.Zero, ct);
        await using var enumerator = stream.GetAsyncEnumerator(ct);

        // ACT
        await DispatchAsync(1).WaitAsync(TimeSpan.FromSeconds(5), ct);
        var moved = await enumerator.MoveNextAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5), ct);

        // ASSERT
        Assert.True(moved);
        Assert.Equal([1], enumerator.Current.Select(c => c.Entity.Id));
    }

    [Fact]
    public async Task ReadChangeBatchesAsync_SplitsMoreChangesThanMaxCountAcrossBatches()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var stream = _tableDependency.ReadChangeBatchesAsync(3, TimeSpan.FromMilliseconds(100), ct);
        List<int[]> batches = [];
        var consume = Task.Run(async () =>
        {
            await foreach (var batch in stream)
                batches.Add([.. batch.Select(c => c.Entity.Id)]);
        }, ct);

        // ACT
        for (var id = 1; id <= 7; id++)
            await DispatchAsync(id).WaitAsync(TimeSpan.FromSeconds(5), ct);
        await Task.Delay(300, ct);
        RaiseStatus(TableDependencyStatus.StopDueToCancellation);
        await consume.WaitAsync(TimeSpan.FromSeconds(5), ct);

        // ASSERT
        Assert.All(batches, b => Assert.InRange(b.Length, 1, 3));
        Assert.Equal(Enumerable.Range(1, 7), batches.SelectMany(b => b));
    }

    [Fact]
    public async Task ReadChangeBatchesAsync_DispatchAfterTheConsumerLeft_Throws()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        _tableDependency.OnChangedAsync = null;
        var stream = _tableDependency.ReadChangeBatchesAsync(1, TimeSpan.Zero, ct);
        var handler = _tableDependency.OnChangedAsync!;
        await handler(Change(1));

        // ACT
        await foreach (var _ in stream.WithCancellation(ct))
            break;
        var error = await Record.ExceptionAsync(() => handler(Change(2)));

        // ASSERT
        Assert.IsType<InvalidOperationException>(error);
        await Assert.ThrowsAsync<InvalidOperationException>(() => _tableDependency.OnChangedAsync!(Change(9)));
    }

    [Fact]
    public async Task ReadChangeBatchesAsync_ConsumerLeaves_ReleasesAListenerWaitingOnAFullBuffer()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var stream = _tableDependency.ReadChangeBatchesAsync(1, TimeSpan.Zero, ct);
        await DispatchAsync(1).WaitAsync(TimeSpan.FromSeconds(5), ct);
        var second = DispatchAsync(2);
        Task? blocked = null;
        var blockedBeforeLeaving = false;

        // ACT
        await foreach (var _ in stream.WithCancellation(ct))
        {
            // Reading the first change frees the slot for the second; the third then waits on the full buffer.
            await second.WaitAsync(TimeSpan.FromSeconds(5), ct);
            blocked = DispatchAsync(3);
            await Task.Delay(100, ct);
            blockedBeforeLeaving = !blocked.IsCompleted;
            break;
        }

        var error = await Record.ExceptionAsync(() => blocked!.WaitAsync(TimeSpan.FromSeconds(5), ct));

        // ASSERT
        Assert.True(blockedBeforeLeaving);
        Assert.IsType<InvalidOperationException>(error);
    }

    [Theory]
    [InlineData(0, 1)]
    [InlineData(1, -2)]
    public void ReadChangeBatchesAsync_InvalidLimits_Throw(int maxCount, int maxWaitMs)
    {
        // ARRANGE / ACT
        var error = Record.Exception(() => _tableDependency.ReadChangeBatchesAsync(maxCount, TimeSpan.FromMilliseconds(maxWaitMs), TestContext.Current.CancellationToken));

        // ASSERT
        Assert.IsType<ArgumentOutOfRangeException>(error);
    }
}