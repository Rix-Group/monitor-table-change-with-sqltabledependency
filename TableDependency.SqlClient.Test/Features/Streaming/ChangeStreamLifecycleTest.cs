using NSubstitute;
using System.Globalization;
using TableDependency.SqlClient.Base.Enums;
using TableDependency.SqlClient.Base.EventArgs;
using TableDependency.SqlClient.Base.Interfaces;
using TableDependency.SqlClient.Streaming;

namespace TableDependency.SqlClient.Test.Features.Streaming;

public class ChangeStreamLifecycleTest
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
    public async Task ReadChangesAsync_CancelledWhileIdle_LaterChangeIsNotSilentlyAcknowledged()
    {
        // ARRANGE
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        _tableDependency.OnChangedAsync = null;
        var stream = _tableDependency.ReadChangesAsync(cts.Token);
        var consume = Task.Run(async () => { await foreach (var _ in stream) { } }, TestContext.Current.CancellationToken);
        await cts.CancelAsync();
        await Record.ExceptionAsync(() => consume.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken));

        // ACT
        var error = _tableDependency.OnChangedAsync is { } handler ? await Record.ExceptionAsync(() => handler(Change(1))) : null;

        // ASSERT
        Assert.IsType<InvalidOperationException>(error);
    }

    [Fact]
    public async Task ReadChangeBatchesAsync_ConsumerLeft_LaterChangeIsNotSilentlyAcknowledged()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        _tableDependency.OnChangedAsync = null;
        var stream = _tableDependency.ReadChangeBatchesAsync(1, TimeSpan.Zero, ct);
        await DispatchAsync(1).WaitAsync(TimeSpan.FromSeconds(5), ct);
        await foreach (var _ in stream)
            break;

        // ACT
        var error = _tableDependency.OnChangedAsync is { } handler ? await Record.ExceptionAsync(() => handler(Change(2))) : null;

        // ASSERT
        Assert.IsType<InvalidOperationException>(error);
    }

    [Fact]
    public async Task ReadChangesAsync_EarlierStreamClosed_LaterStreamKeepsReceiving()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        _tableDependency.OnChangedAsync = null;
        var first = _tableDependency.ReadChangesAsync(ct);
        var second = _tableDependency.ReadChangesAsync(ct);
        await using var secondEnumerator = second.GetAsyncEnumerator(ct);
        await first.GetAsyncEnumerator(ct).DisposeAsync();

        // ACT
        var dispatch = DispatchAsync(1);
        var moved = await secondEnumerator.MoveNextAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5), ct);
        var receivedId = secondEnumerator.Current.Entity.Id;
        var next = secondEnumerator.MoveNextAsync();
        var dispatchError = await Record.ExceptionAsync(() => dispatch.WaitAsync(TimeSpan.FromSeconds(5), ct));
        RaiseStatus(TableDependencyStatus.StopDueToCancellation);
        await next;

        // ASSERT
        Assert.True(moved);
        Assert.Equal(1, receivedId);
        Assert.Null(dispatchError);
    }

    [Fact]
    public async Task ReadChangesAsync_LaterStreamClosed_EarlierStreamKeepsReceiving()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        _tableDependency.OnChangedAsync = null;
        var first = _tableDependency.ReadChangesAsync(ct);
        var second = _tableDependency.ReadChangesAsync(ct);
        await using var firstEnumerator = first.GetAsyncEnumerator(ct);
        await second.GetAsyncEnumerator(ct).DisposeAsync();

        // ACT
        var dispatch = DispatchAsync(1);
        var moved = await firstEnumerator.MoveNextAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5), ct);
        var next = firstEnumerator.MoveNextAsync();
        var dispatchError = await Record.ExceptionAsync(() => dispatch.WaitAsync(TimeSpan.FromSeconds(5), ct));
        RaiseStatus(TableDependencyStatus.StopDueToCancellation);
        await next;

        // ASSERT
        Assert.True(moved);
        Assert.Null(dispatchError);
    }

    [Fact]
    public async Task ReadChangeBatchesAsync_Cancelled_YieldsBufferedChangesBeforeEnding()
    {
        // ARRANGE
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var ct = TestContext.Current.CancellationToken;
        var stream = _tableDependency.ReadChangeBatchesAsync(2, TimeSpan.FromMilliseconds(50), cts.Token);
        List<int> received = [];
        await DispatchAsync(1).WaitAsync(TimeSpan.FromSeconds(5), ct);
        await DispatchAsync(2).WaitAsync(TimeSpan.FromSeconds(5), ct);

        // ACT
        var loopError = await Record.ExceptionAsync(async () =>
        {
            await foreach (var batch in stream)
            {
                received.AddRange(batch.Select(c => c.Entity.Id));
                if (received.Count == 2)
                {
                    await DispatchAsync(3).WaitAsync(TimeSpan.FromSeconds(5), ct);
                    await cts.CancelAsync();
                }
            }
        });

        // ASSERT
        Assert.Equal([1, 2, 3], received);
        Assert.IsAssignableFrom<OperationCanceledException>(loopError);
    }

    [Fact]
    public async Task ReadChangeBatchesAsync_CancelledWhileCollecting_YieldsThePartialBatch()
    {
        // ARRANGE
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var ct = TestContext.Current.CancellationToken;
        var stream = _tableDependency.ReadChangeBatchesAsync(10, TimeSpan.FromMinutes(5), cts.Token);
        await using var enumerator = stream.GetAsyncEnumerator(ct);
        await DispatchAsync(1).WaitAsync(TimeSpan.FromSeconds(5), ct);

        // ACT
        var move = enumerator.MoveNextAsync().AsTask();
        await Task.Delay(100, ct);
        await cts.CancelAsync();
        var moved = await move.WaitAsync(TimeSpan.FromSeconds(5), ct);

        // ASSERT
        Assert.True(moved);
        Assert.Equal([1], enumerator.Current.Select(c => c.Entity.Id));
    }

    [Fact]
    public async Task ReadChangeBatchesAsync_InfiniteWait_BatchesByCountOnly()
    {
        // ARRANGE
        var ct = TestContext.Current.CancellationToken;
        var stream = _tableDependency.ReadChangeBatchesAsync(2, Timeout.InfiniteTimeSpan, ct);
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
    public void ReadChangeBatchesAsync_WaitBeyondTimerLimit_ThrowsAtCreation()
    {
        // ARRANGE / ACT
        var error = Record.Exception(() => _tableDependency.ReadChangeBatchesAsync(1, TimeSpan.MaxValue, TestContext.Current.CancellationToken));

        // ASSERT
        Assert.IsType<ArgumentOutOfRangeException>(error);
    }
}