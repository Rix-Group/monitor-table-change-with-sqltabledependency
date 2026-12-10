using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using NSubstitute;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using TableDependency.SqlClient.Base.Enums;
using TableDependency.SqlClient.Base.EventArgs;
using TableDependency.SqlClient.Base.Interfaces;

using TableDependency.SqlClient.Hosting;

namespace TableDependency.SqlClient.Test.Features.Hosting;

public class SqlTableDependencyWorkerTests
{
    private readonly ILogger _logger = Substitute.For<ILogger>();
    private readonly IHostApplicationLifetime _lifetime = Substitute.For<IHostApplicationLifetime>();
    private readonly IServiceProvider _serviceProvider = Substitute.For<IServiceProvider>();
    private readonly ISqlServerProbe _probe = Substitute.For<ISqlServerProbe>();
    private readonly ITableDependencyBuilder<TestEntity> _builder = Substitute.For<ITableDependencyBuilder<TestEntity>>();
    private readonly ITableDependency<TestEntity> _tableDependency = Substitute.For<ITableDependency<TestEntity>>();
    private readonly TableDependencyWorkerHealth _health = new();

    private readonly TestWorker _underTest;

    public SqlTableDependencyWorkerTests()
    {
        _builder.BuildAsync(Arg.Any<ILogger?>(), Arg.Any<CancellationToken>())
            .Returns(_ => _tableDependency);

        _tableDependency.StartAsync(Arg.Any<int>(), Arg.Any<int>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(callInfo => Task.Delay(Timeout.InfiniteTimeSpan, callInfo.Arg<CancellationToken>()));

        _tableDependency.DisposeAsync()
            .Returns(_ => ValueTask.CompletedTask);

        // The streak tests below pin the opt-in give-up; the default keep-retrying escalation has its own tests.
        _underTest = new(_logger, _lifetime, _serviceProvider, _probe, _builder, _health)
        {
            Delay = TimeSpan.FromSeconds(0.5),
            GiveUpAfterMaxConsecutiveFailures = true
        };
    }

    [Fact]
    public async Task ExecuteAsync_RetriesUntilDatabaseOnline()
    {
        // ARRANGE - ThrowIfOffline surfaces the real error on the first attempt, then succeeds.
        _probe.ThrowIfOfflineAsync(Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromException(new InvalidOperationException("offline")), _ => Task.CompletedTask);

        // ACT
        await _underTest.StartAsync(TestContext.Current.CancellationToken);
        await WaitUntilAsync(() => StartCount() > 0);
        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT
        await _probe.Received(2)
            .ThrowIfOfflineAsync(Arg.Any<CancellationToken>());
        await _tableDependency.Received(1)
            .StartAsync(120, 180, true, Arg.Any<CancellationToken>());
        await _tableDependency.Received(1)
            .DisposeAsync();
    }

    [Fact]
    public async Task ExecuteAsync_RetriesWhenListenerFails_AndRecoversHealth()
    {
        // ARRANGE - first start throws, second start connects (WaitingForNotification) and keeps running.
        _probe.ThrowIfOfflineAsync(Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);

        Func<StatusChangedEventArgs, Task>? onStatusChanged = null;
        _tableDependency.When(td => td.OnStatusChangedAsync = Arg.Any<Func<StatusChangedEventArgs, Task>>())
            .Do(callInfo => onStatusChanged = callInfo.Arg<Func<StatusChangedEventArgs, Task>>());

        _tableDependency.StartAsync(Arg.Any<int>(), Arg.Any<int>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromException(new InvalidOperationException("start failed")),
                async callInfo =>
                {
                    await onStatusChanged!(new(TableDependencyStatus.WaitingForNotification, "server", "database", "sender", CultureInfo.CurrentCulture));
                    await Task.Delay(Timeout.InfiniteTimeSpan, callInfo.Arg<CancellationToken>());
                });

        // ACT
        await _underTest.StartAsync(TestContext.Current.CancellationToken);
        await WaitUntilAsync(() => _health.IsHealthy && StartCount() > 1);
        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT - retried, and the transient fault was cleared by the connection, not merely by the next attempt starting.
        await _tableDependency.Received(2)
            .StartAsync(120, 180, true, Arg.Any<CancellationToken>());
        await _tableDependency.Received(2)
            .DisposeAsync();
        Assert.True(_health.IsHealthy);
    }

    [Fact]
    public async Task ExecuteAsync_DoesNotRecoverHealthUntilListenerConnects()
    {
        // ARRANGE - the first run fails, the second parks without ever reaching WaitingForNotification. Recovering per attempt instead of per connection would report healthy for the whole of that parked run.
        _underTest.Delay = TimeSpan.FromSeconds(0.05);
        _underTest.MaxConsecutiveFailures = 10;

        _probe.ThrowIfOfflineAsync(Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);

        _tableDependency.StartAsync(Arg.Any<int>(), Arg.Any<int>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromException(new InvalidOperationException("start failed")),
                callInfo => Task.Delay(Timeout.InfiniteTimeSpan, callInfo.Arg<CancellationToken>()));

        // ACT
        await _underTest.StartAsync(TestContext.Current.CancellationToken);
        await WaitUntilAsync(() => StartCount() > 1);

        // ASSERT - read while the second run is parked, so the state cannot move under the assertions.
        Assert.Equal(2, StartCount());
        Assert.False(_health.IsHealthy);
        Assert.Equal("Error in Test Worker (attempt 1 of 10); retrying in 00:00:00.0500000.", _health.Reason);

        await _underTest.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task ExecuteAsync_GivesUpAfterMaxConsecutiveFailures()
    {
        // ARRANGE
        _underTest.Delay = TimeSpan.FromSeconds(0.1);
        _underTest.MaxConsecutiveFailures = 3;

        _probe.ThrowIfOfflineAsync(Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);

        _tableDependency.StartAsync(Arg.Any<int>(), Arg.Any<int>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromException(new InvalidOperationException("start failed")));

        // ACT
        await _underTest.StartAsync(TestContext.Current.CancellationToken);
        await WaitUntilAsync(GaveUp);
        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT - stopped after exactly MaxConsecutiveFailures attempts, marked unhealthy with the last error.
        await _tableDependency.Received(3)
            .StartAsync(120, 180, true, Arg.Any<CancellationToken>());
        Assert.False(_health.IsHealthy);
        Assert.Equal("Test Worker stopped after 3 consecutive failures; manual intervention required. Last error: start failed", _health.Reason);
    }

    [Fact]
    public async Task ExecuteAsync_DoesNotGiveUpWhenFailuresAreSeparatedByHealthyRuns()
    {
        // ARRANGE - every run connects and then holds the connection for longer than Delay before throwing, which is what makes it a genuine recovery, so failures are never consecutive.
        _underTest.Delay = TimeSpan.FromSeconds(0.05);
        _underTest.MaxConsecutiveFailures = 2;

        _probe.ThrowIfOfflineAsync(Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);

        Func<StatusChangedEventArgs, Task>? onStatusChanged = null;
        _tableDependency.When(td => td.OnStatusChangedAsync = Arg.Any<Func<StatusChangedEventArgs, Task>>())
            .Do(callInfo => onStatusChanged = callInfo.Arg<Func<StatusChangedEventArgs, Task>>());

        _tableDependency.StartAsync(Arg.Any<int>(), Arg.Any<int>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(async callInfo =>
            {
                await onStatusChanged!(new(TableDependencyStatus.WaitingForNotification, "server", "database", "sender", CultureInfo.CurrentCulture));
                await Task.Delay(_underTest.Delay * 3, callInfo.Arg<CancellationToken>());
                throw new InvalidOperationException("start failed after running");
            });

        // ACT
        await _underTest.StartAsync(TestContext.Current.CancellationToken);
        await WaitUntilAsync(() => StartCount() > _underTest.MaxConsecutiveFailures);
        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT - kept retrying past MaxConsecutiveFailures without ever giving up, because each healthy run reset the streak.
        var starts = StartCount();
        Assert.True(starts > _underTest.MaxConsecutiveFailures, $"Expected more than {_underTest.MaxConsecutiveFailures} starts, got {starts}.");
        _logger.DidNotReceive().Log(LogLevel.Critical, Arg.Any<EventId>(), Arg.Any<object>(), Arg.Any<Exception>(), Arg.Any<Func<object, Exception?, string>>());
    }

    // Listener raises OnException then returns normally; a null Exception must still count, using the event message.
    [Theory]
    [InlineData("listener died", "message", "listener died")]
    [InlineData(null, "listener died with no exception", "listener died with no exception")]
    public async Task ExecuteAsync_GivesUpWhenListenerSwallowsItsOwnFault(string? exceptionMessage, string eventMessage, string expectedLastError)
    {
        // ARRANGE
        _underTest.Delay = TimeSpan.FromSeconds(0.1);
        _underTest.MaxConsecutiveFailures = 3;

        _probe.ThrowIfOfflineAsync(Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);

        Func<ExceptionEventArgs, Task>? onException = null;
        _tableDependency.When(td => td.OnExceptionAsync = Arg.Any<Func<ExceptionEventArgs, Task>>())
            .Do(callInfo => onException = callInfo.Arg<Func<ExceptionEventArgs, Task>>());

        var exception = exceptionMessage is null ? null : new InvalidOperationException(exceptionMessage);
        _tableDependency.StartAsync(Arg.Any<int>(), Arg.Any<int>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(_ => onException!(new(eventMessage, exception, "server", "database", "sender", CultureInfo.CurrentCulture)));

        // ACT
        await _underTest.StartAsync(TestContext.Current.CancellationToken);
        await WaitUntilAsync(GaveUp);
        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT - the swallowed fault counted towards the streak instead of resetting it, so the worker gave up and faulted health.
        await _tableDependency.Received(3)
            .StartAsync(120, 180, true, Arg.Any<CancellationToken>());
        Assert.False(_health.IsHealthy);
        Assert.Equal($"Test Worker stopped after 3 consecutive failures; manual intervention required. Last error: {expectedLastError}", _health.Reason);
    }

    [Fact]
    public async Task ExecuteAsync_DoesNotTreatStartedAsRecovery()
    {
        // ARRANGE - Started is raised before the listener opens its connection, so it is no evidence the listener came up and must not reset the streak.
        _underTest.Delay = TimeSpan.FromSeconds(0.1);
        _underTest.MaxConsecutiveFailures = 3;

        _probe.ThrowIfOfflineAsync(Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);

        Func<StatusChangedEventArgs, Task>? onStatusChanged = null;
        _tableDependency.When(td => td.OnStatusChangedAsync = Arg.Any<Func<StatusChangedEventArgs, Task>>())
            .Do(callInfo => onStatusChanged = callInfo.Arg<Func<StatusChangedEventArgs, Task>>());

        _tableDependency.StartAsync(Arg.Any<int>(), Arg.Any<int>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(async _ =>
            {
                await onStatusChanged!(new(TableDependencyStatus.Started, "server", "database", "sender", CultureInfo.CurrentCulture));
                throw new InvalidOperationException("connection never opened");
            });

        // ACT
        await _underTest.StartAsync(TestContext.Current.CancellationToken);
        await WaitUntilAsync(GaveUp);
        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT
        await _tableDependency.Received(3)
            .StartAsync(120, 180, true, Arg.Any<CancellationToken>());
        Assert.False(_health.IsHealthy);
        Assert.Equal("Test Worker stopped after 3 consecutive failures; manual intervention required. Last error: connection never opened", _health.Reason);
    }

    [Fact]
    public async Task ExecuteAsync_GivesUpWhenListenerConnectsThenDiesImmediately()
    {
        // ARRANGE - every run reaches WaitingForNotification and then dies straight back down. Connecting is not on its own a recovery, or this crash loop would reset the streak every attempt and rebuild Service Broker objects forever without ever alarming.
        _underTest.Delay = TimeSpan.FromSeconds(0.1);
        _underTest.MaxConsecutiveFailures = 3;

        _probe.ThrowIfOfflineAsync(Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);

        Func<StatusChangedEventArgs, Task>? onStatusChanged = null;
        _tableDependency.When(td => td.OnStatusChangedAsync = Arg.Any<Func<StatusChangedEventArgs, Task>>())
            .Do(callInfo => onStatusChanged = callInfo.Arg<Func<StatusChangedEventArgs, Task>>());

        _tableDependency.StartAsync(Arg.Any<int>(), Arg.Any<int>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(async _ =>
            {
                await onStatusChanged!(new(TableDependencyStatus.WaitingForNotification, "server", "database", "sender", CultureInfo.CurrentCulture));
                throw new InvalidOperationException("queue unusable");
            });

        // ACT
        await _underTest.StartAsync(TestContext.Current.CancellationToken);
        await WaitUntilAsync(GaveUp);
        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT
        await _tableDependency.Received(3)
            .StartAsync(120, 180, true, Arg.Any<CancellationToken>());
        Assert.False(_health.IsHealthy);
        Assert.Equal("Test Worker stopped after 3 consecutive failures; manual intervention required. Last error: queue unusable", _health.Reason);
    }

    [Fact]
    public async Task ExecuteAsync_CountsCleanReturnAsFailureAndDoesNotReportAStaleFault()
    {
        // ARRANGE - the listener reports a fault, re-establishes its connection, then returns without reporting anything further. It is no longer listening, so that counts as a failure, but the cleared fault is stale and must not be named as the cause.
        _underTest.Delay = TimeSpan.FromSeconds(0.05);
        _underTest.MaxConsecutiveFailures = 1;

        _probe.ThrowIfOfflineAsync(Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);

        Func<StatusChangedEventArgs, Task>? onStatusChanged = null;
        Func<ExceptionEventArgs, Task>? onException = null;
        _tableDependency.When(td => td.OnStatusChangedAsync = Arg.Any<Func<StatusChangedEventArgs, Task>>())
            .Do(callInfo => onStatusChanged = callInfo.Arg<Func<StatusChangedEventArgs, Task>>());
        _tableDependency.When(td => td.OnExceptionAsync = Arg.Any<Func<ExceptionEventArgs, Task>>())
            .Do(callInfo => onException = callInfo.Arg<Func<ExceptionEventArgs, Task>>());

        _tableDependency.StartAsync(Arg.Any<int>(), Arg.Any<int>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(async _ =>
            {
                await onException!(new("transient", new InvalidOperationException("connection dropped"), "server", "database", "sender", CultureInfo.CurrentCulture));
                await onStatusChanged!(new(TableDependencyStatus.WaitingForNotification, "server", "database", "sender", CultureInfo.CurrentCulture));
            });

        // ACT
        await _underTest.StartAsync(TestContext.Current.CancellationToken);
        await WaitUntilAsync(GaveUp);
        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT - the clean return was counted, attributed to the synthetic stop rather than the reconnected-away fault.
        Assert.False(_health.IsHealthy);
        Assert.Equal("Test Worker stopped after 1 consecutive failures; manual intervention required. Last error: Test Worker listener stopped without reporting an error.", _health.Reason);
        Assert.DoesNotContain("connection dropped", _health.Reason);
    }

    // The listener signals shutdown either way; only whether it also throws differs, and the clean return is the StopDueToProcessShutdown path, which the loop condition alone cannot catch because the listener is disposed and cleared before it is re-evaluated.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ExecuteAsync_StopsRetryingWhenListenerIsShuttingDown(bool listenerThrows)
    {
        // ARRANGE - a short delay so a worker that wrongly restarts racks up starts well inside the wait below.
        _underTest.Delay = TimeSpan.FromSeconds(0.05);

        _probe.ThrowIfOfflineAsync(Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);

        _tableDependency.ShuttingDown
            .Returns(true);
        _tableDependency.StartAsync(Arg.Any<int>(), Arg.Any<int>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(_ => listenerThrows
                ? Task.FromException(new InvalidOperationException("start failed"))
                : Task.CompletedTask);

        // ACT - waiting on the absence of a second start, so a plain delay is right here. The timeout is a handful of Delays, which is all a wrongly-restarting worker needs to rack one up.
        await _underTest.StartAsync(TestContext.Current.CancellationToken);
        await Task.Delay(TimeSpan.FromSeconds(0.3), TestContext.Current.CancellationToken);
        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT - did not keep retrying once the listener signalled shutdown.
        await _tableDependency.Received(1)
            .StartAsync(120, 180, true, Arg.Any<CancellationToken>());
        await _tableDependency.Received(1)
            .DisposeAsync();
    }

    [Fact]
    public async Task ExecuteAsync_HandlerFault_IsRethrownToTheListener()
    {
        // ARRANGE
        Func<RecordChangedEventArgs<TestEntity>, Task>? onChanged = null;
        _underTest.HandlerFault = new FormatException("handler failed");
        _probe.ThrowIfOfflineAsync(Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);
        _tableDependency.When(td => td.OnChangedAsync = Arg.Any<Func<RecordChangedEventArgs<TestEntity>, Task>>())
            .Do(callInfo => onChanged = callInfo.Arg<Func<RecordChangedEventArgs<TestEntity>, Task>>());

        // ACT
        await _underTest.StartAsync(TestContext.Current.CancellationToken);
        await WaitUntilAsync(() => onChanged is not null);
        var error = await Record.ExceptionAsync(() => onChanged!(new(ChangeType.Insert, new TestEntity())));
        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT
        Assert.Same(_underTest.HandlerFault, error);
    }

    [Fact]
    public async Task ExecuteAsync_DatabaseNeverOnline_GivesUpWithoutBuildingAListener()
    {
        // ARRANGE
        _underTest.Delay = TimeSpan.FromSeconds(0.05);
        _underTest.MaxConsecutiveFailures = 3;
        _probe.ThrowIfOfflineAsync(Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromException(new TimeoutException("offline")));

        // ACT
        await _underTest.StartAsync(TestContext.Current.CancellationToken);
        await WaitUntilAsync(GaveUp);
        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT
        await _probe.Received(3).ThrowIfOfflineAsync(Arg.Any<CancellationToken>());
        await _builder.DidNotReceive().BuildAsync(Arg.Any<ILogger?>(), Arg.Any<CancellationToken>());
        Assert.False(_health.IsHealthy);
        Assert.Contains("offline", _health.Reason);
    }

    [Fact]
    public async Task ExecuteAsync_KeepsRetryingPastMaxConsecutiveFailures_AndEscalatesOnce()
    {
        // ARRANGE
        _underTest.GiveUpAfterMaxConsecutiveFailures = false;
        _underTest.Delay = TimeSpan.FromSeconds(0.02);
        _underTest.MaxDelay = TimeSpan.FromSeconds(0.04);
        _underTest.MaxConsecutiveFailures = 3;

        _probe.ThrowIfOfflineAsync(Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);
        _tableDependency.StartAsync(Arg.Any<int>(), Arg.Any<int>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromException(new InvalidOperationException("start failed")));

        // ACT
        await _underTest.StartAsync(TestContext.Current.CancellationToken);
        await WaitUntilAsync(() => StartCount() > 6);
        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT - kept going past the threshold, alarmed once, and health still asks for intervention.
        Assert.True(StartCount() > 6, $"Expected more than 6 starts, got {StartCount()}.");
        _logger.Received(1).Log(LogLevel.Critical, Arg.Any<EventId>(), Arg.Any<object>(), Arg.Any<Exception>(), Arg.Any<Func<object, Exception?, string>>());
        Assert.False(_health.IsHealthy);
        Assert.Contains("manual intervention required", _health.Reason);
        Assert.Contains("start failed", _health.Reason);
    }

    [Fact]
    public async Task ExecuteAsync_RecoversHealthWhenAListenerConnectsAfterEscalation()
    {
        // ARRANGE - escalate on the first failure, then connect.
        _underTest.GiveUpAfterMaxConsecutiveFailures = false;
        _underTest.Delay = TimeSpan.FromSeconds(0.02);
        _underTest.MaxConsecutiveFailures = 1;

        _probe.ThrowIfOfflineAsync(Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);

        Func<StatusChangedEventArgs, Task>? onStatusChanged = null;
        _tableDependency.When(td => td.OnStatusChangedAsync = Arg.Any<Func<StatusChangedEventArgs, Task>>())
            .Do(callInfo => onStatusChanged = callInfo.Arg<Func<StatusChangedEventArgs, Task>>());

        _tableDependency.StartAsync(Arg.Any<int>(), Arg.Any<int>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromException(new InvalidOperationException("start failed")),
                async callInfo =>
                {
                    await onStatusChanged!(new(TableDependencyStatus.WaitingForNotification, "server", "database", "sender", CultureInfo.CurrentCulture));
                    await Task.Delay(Timeout.InfiniteTimeSpan, callInfo.Arg<CancellationToken>());
                });

        // ACT
        await _underTest.StartAsync(TestContext.Current.CancellationToken);
        await WaitUntilAsync(() => _health.IsHealthy && StartCount() > 1);
        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT
        Assert.Equal(2, StartCount());
        Assert.True(_health.IsHealthy);
    }

    [Fact]
    public void RetryDelay_IsDelayUntilEscalation_ThenDoublesUpToMaxDelayWithJitter()
    {
        // ARRANGE
        _underTest.Delay = TimeSpan.FromSeconds(10);
        _underTest.MaxDelay = TimeSpan.FromSeconds(60);
        _underTest.MaxConsecutiveFailures = 3;

        // ACT / ASSERT - jitter only ever shortens, by at most 20%.
        Assert.Equal(TimeSpan.FromSeconds(10), _underTest.RetryDelay(1));
        Assert.Equal(TimeSpan.FromSeconds(10), _underTest.RetryDelay(2));
        AssertWithinJitter(TimeSpan.FromSeconds(20), _underTest.RetryDelay(3));
        AssertWithinJitter(TimeSpan.FromSeconds(40), _underTest.RetryDelay(4));
        AssertWithinJitter(TimeSpan.FromSeconds(60), _underTest.RetryDelay(5));
        AssertWithinJitter(TimeSpan.FromSeconds(60), _underTest.RetryDelay(int.MaxValue));

        static void AssertWithinJitter(TimeSpan expected, TimeSpan actual)
            => Assert.InRange(actual, expected * 0.8, expected);
    }

    [Fact]
    public async Task ExecuteAsync_PoisonChange_IsRethrownUntilMaxChangeAttempts_ThenSkipped()
    {
        // ARRANGE
        _underTest.MaxChangeAttempts = 3;
        _underTest.HandlerFault = new FormatException("bad row");
        var onChanged = await StartAndCaptureOnChangedAsync();
        var change = new RecordChangedEventArgs<TestEntity>(ChangeType.Insert, new TestEntity()) { ChangeId = Guid.NewGuid() };

        // ACT
        var first = await Record.ExceptionAsync(() => onChanged(change));
        var second = await Record.ExceptionAsync(() => onChanged(change));
        var third = await Record.ExceptionAsync(() => onChanged(change));
        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT - redelivered (rethrown) twice, then committed (no throw) with a critical record of the skip.
        Assert.Same(_underTest.HandlerFault, first);
        Assert.Same(_underTest.HandlerFault, second);
        Assert.Null(third);
        Assert.Equal(3, _underTest.Handled.Count);
        _logger.Received(1).Log(LogLevel.Critical, Arg.Any<EventId>(), Arg.Is<object>(o => o != null && o.ToString()!.Contains(change.ChangeId.ToString()!)), _underTest.HandlerFault, Arg.Any<Func<object, Exception?, string>>());
    }

    [Fact]
    public async Task ExecuteAsync_PoisonCount_ResetsWhenTheChangeSucceeds()
    {
        // ARRANGE
        _underTest.MaxChangeAttempts = 2;
        var onChanged = await StartAndCaptureOnChangedAsync();
        var a = NewChange();
        _underTest.HandlerFault = new FormatException("transient");

        // ACT
        var aFails = await Record.ExceptionAsync(() => onChanged(a));
        _underTest.HandlerFault = null;
        await onChanged(a);
        _underTest.HandlerFault = new FormatException("transient");
        var aFailsAfterSuccess = await Record.ExceptionAsync(() => onChanged(a));
        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT - the success cleared the count, so the next failure is a first failure again.
        Assert.NotNull(aFails);
        Assert.NotNull(aFailsAfterSuccess);
        AssertNoChangeSkipped();
    }

    [Fact]
    public async Task ExecuteAsync_PoisonCount_SurvivesAnotherChangeFailing()
    {
        // ARRANGE
        _underTest.MaxChangeAttempts = 2;
        _underTest.HandlerFault = new FormatException("bad row");
        var onChanged = await StartAndCaptureOnChangedAsync();
        var a = NewChange();
        var b = NewChange();

        // ACT
        var aFirst = await Record.ExceptionAsync(() => onChanged(a));
        var bFirst = await Record.ExceptionAsync(() => onChanged(b));
        var aSecond = await Record.ExceptionAsync(() => onChanged(a));
        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT - b failing in between did not reset a, so a's second failure skips it.
        Assert.NotNull(aFirst);
        Assert.NotNull(bFirst);
        Assert.Null(aSecond);
        AssertChangeSkipped(a, times: 1);
    }

    // The review case: a rollback redelivers the whole receive, so a change skipped earlier in it comes back alongside the next poison change.
    [Fact]
    public async Task ExecuteAsync_TwoPoisonChangesInOneReceive_AreBothSkippedAndTheReceiveCommits()
    {
        // ARRANGE
        _underTest.MaxChangeAttempts = 2;
        _underTest.HandlerFault = new FormatException("bad row");
        var onChanged = await StartAndCaptureOnChangedAsync();
        var a = NewChange();
        var b = NewChange();

        // ACT - replay the receive until it dispatches without a throw, as a persisted listener would.
        var receives = 0;
        var committed = false;
        while (!committed && receives < 10)
        {
            receives++;
            committed = await ReceiveAsync(onChanged, a, b);
        }

        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT - committed on the third receive; each change reached the hook exactly once and a was not handled again once skipped.
        Assert.True(committed, $"The receive never committed after {receives} attempts.");
        Assert.Equal(3, receives);
        AssertChangeSkipped(a, times: 1);
        AssertChangeSkipped(b, times: 1);
        Assert.Equal(2, _underTest.Handled.Count(h => h.ChangeId == a.ChangeId));
        Assert.Equal(2, _underTest.Handled.Count(h => h.ChangeId == b.ChangeId));
    }

    [Fact]
    public async Task ExecuteAsync_SkippedChangeRedelivered_IsAcknowledgedWithoutTheHandler()
    {
        // ARRANGE
        _underTest.MaxChangeAttempts = 1;
        _underTest.HandlerFault = new FormatException("bad row");
        var onChanged = await StartAndCaptureOnChangedAsync();
        var a = NewChange();

        // ACT
        await onChanged(a);
        _underTest.Handled.Clear();
        var redelivered = await Record.ExceptionAsync(() => onChanged(a));
        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT
        Assert.Null(redelivered);
        Assert.Empty(_underTest.Handled);
        AssertChangeSkipped(a, times: 1);
    }

    [Fact]
    public async Task ExecuteAsync_PoisonTracking_ForgetsTheOldestChangesBeyondItsLimit()
    {
        // ARRANGE
        _underTest.MaxChangeAttempts = 1;
        _underTest.HandlerFault = new FormatException("bad row");
        var onChanged = await StartAndCaptureOnChangedAsync();
        var first = NewChange();
        await onChanged(first);

        // ACT - enough other failing changes to push the first out of tracking.
        for (var i = 0; i < SqlTableDependencyWorker<TestEntity>.TrackedChangeLimit; i++)
            await onChanged(NewChange());

        _underTest.Handled.Clear();
        await onChanged(first);
        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT - forgotten, so the handler ran again rather than the change being acknowledged from memory.
        Assert.Same(first, Assert.Single(_underTest.Handled));
    }

    // No id (a change queued by a pre-11.0.4 trigger) cannot be counted, and 0 opts out: both keep plain at-least-once.
    [Theory]
    [InlineData(true, 5)]
    [InlineData(false, 0)]
    public async Task ExecuteAsync_PoisonChange_AlwaysRethrows_WithoutAChangeIdOrWhenDisabled(bool withoutChangeId, int maxChangeAttempts)
    {
        // ARRANGE
        _underTest.MaxChangeAttempts = maxChangeAttempts;
        _underTest.HandlerFault = new FormatException("bad row");
        var onChanged = await StartAndCaptureOnChangedAsync();
        var change = new RecordChangedEventArgs<TestEntity>(ChangeType.Insert, new TestEntity()) { ChangeId = withoutChangeId ? null : Guid.NewGuid() };

        // ACT
        List<Exception?> errors = [];
        for (var i = 0; i < 10; i++)
            errors.Add(await Record.ExceptionAsync(() => onChanged(change)));
        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT
        Assert.All(errors, error => Assert.Same(_underTest.HandlerFault, error));
    }

    [Fact]
    public async Task ExecuteAsync_PoisonHookThatThrows_KeepsTheChangeForRedelivery()
    {
        // ARRANGE
        _underTest.MaxChangeAttempts = 1;
        _underTest.HandlerFault = new FormatException("bad row");
        _underTest.PoisonFault = new InvalidOperationException("could not park it");
        var onChanged = await StartAndCaptureOnChangedAsync();
        var change = new RecordChangedEventArgs<TestEntity>(ChangeType.Insert, new TestEntity()) { ChangeId = Guid.NewGuid() };

        // ACT
        var error = await Record.ExceptionAsync(() => onChanged(change));
        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT
        Assert.Same(_underTest.PoisonFault, error);
    }

    // Life-critical default: a change that keeps failing halts the listener and escalates; it is never committed unhandled unless a worker opts in.
    [Fact]
    public async Task ExecuteAsync_ByDefault_NeverSkipsAPoisonChange()
    {
        // ARRANGE - MaxChangeAttempts left at its default.
        _underTest.HandlerFault = new FormatException("bad row");
        var onChanged = await StartAndCaptureOnChangedAsync();
        var change = NewChange();

        // ACT
        List<Exception?> errors = [];
        for (var i = 0; i < 20; i++)
            errors.Add(await Record.ExceptionAsync(() => onChanged(change)));
        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT
        Assert.Equal(0, _underTest.MaxChangeAttempts);
        Assert.All(errors, error => Assert.Same(_underTest.HandlerFault, error));
        AssertNoChangeSkipped();
    }

    [Fact]
    public async Task StartAsync_SkippingEnabledWithoutAPoisonHook_FailsBeforeTouchingTheDatabase()
    {
        // ARRANGE - a worker that opts into skipping but would only log what it drops.
        var worker = new NoPoisonHookWorker(_logger, _lifetime, _serviceProvider, _probe, _builder, _health) { MaxChangeAttempts = 3 };

        // ACT
        var error = await Record.ExceptionAsync(() => worker.StartAsync(TestContext.Current.CancellationToken));

        // ASSERT
        var invalid = Assert.IsType<InvalidOperationException>(error);
        Assert.Contains("OnPoisonChangeAsync", invalid.Message);
        await _probe.DidNotReceive().ThrowIfOfflineAsync(Arg.Any<CancellationToken>());
        await _builder.DidNotReceive().BuildAsync(Arg.Any<ILogger?>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task StartAsync_SkippingDisabledWithoutAPoisonHook_Starts()
    {
        // ARRANGE
        _probe.ThrowIfOfflineAsync(Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);
        var worker = new NoPoisonHookWorker(_logger, _lifetime, _serviceProvider, _probe, _builder, _health);

        // ACT
        await worker.StartAsync(TestContext.Current.CancellationToken);
        await WaitUntilAsync(() => StartCount() > 0);
        await worker.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT
        Assert.Equal(1, StartCount());
    }

    private sealed class NoPoisonHookWorker(
        ILogger logger,
        IHostApplicationLifetime lifetime,
        IServiceProvider serviceProvider,
        ISqlServerProbe probe,
        ITableDependencyBuilder<TestEntity> builder,
        TableDependencyWorkerHealth health) : SqlTableDependencyWorker<TestEntity>(logger, lifetime, serviceProvider, probe, builder, health)
    {
        protected override string WorkerName => "No Hook Worker";

        protected override Task HandleChangeAsync(RecordChangedEventArgs<TestEntity> e, CancellationToken ct)
            => Task.CompletedTask;
    }

    [Fact]
    public async Task ExecuteAsync_RoutesChangesToHandleChangeAsync()
    {
        // ARRANGE
        Func<RecordChangedEventArgs<TestEntity>, Task>? onChanged = null;

        _probe.ThrowIfOfflineAsync(Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);

        _tableDependency.When(td => td.OnChangedAsync = Arg.Any<Func<RecordChangedEventArgs<TestEntity>, Task>>())
            .Do(callInfo => onChanged = callInfo.Arg<Func<RecordChangedEventArgs<TestEntity>, Task>>());

        // ACT
        await _underTest.StartAsync(CancellationToken.None);
        await WaitUntilAsync(() => onChanged is not null);

        if (onChanged is null)
            Assert.Fail("OnChangedAsync was not assigned.");

        var args = new RecordChangedEventArgs<TestEntity>(ChangeType.Insert, new TestEntity());
        await onChanged(args);

        await _underTest.StopAsync(CancellationToken.None);

        // ASSERT
        Assert.Same(args, Assert.Single(_underTest.Handled));
    }

    [Fact]
    public async Task ExecuteAsync_LogsStatusChangesAndListenerExceptions()
    {
        // ARRANGE
        Func<StatusChangedEventArgs, Task>? onStatusChanged = null;
        Func<ExceptionEventArgs, Task>? onException = null;

        _probe.ThrowIfOfflineAsync(Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);

        _tableDependency.When(td => td.OnStatusChangedAsync = Arg.Any<Func<StatusChangedEventArgs, Task>>())
            .Do(callInfo => onStatusChanged = callInfo.Arg<Func<StatusChangedEventArgs, Task>>());
        _tableDependency.When(td => td.OnExceptionAsync = Arg.Any<Func<ExceptionEventArgs, Task>>())
            .Do(callInfo => onException = callInfo.Arg<Func<ExceptionEventArgs, Task>>());

        // ACT
        await _underTest.StartAsync(CancellationToken.None);
        await WaitUntilAsync(() => onStatusChanged is not null && onException is not null);

        if (onStatusChanged is null || onException is null)
            Assert.Fail("Listener callbacks were not assigned.");

        await onStatusChanged(new(TableDependencyStatus.Started, "server", "database", "sender", CultureInfo.CurrentCulture));
        await onException(new("message", new Exception(), "server", "database", "sender", CultureInfo.CurrentCulture));

        await _underTest.StopAsync(CancellationToken.None);

        // ASSERT
        _logger.Received().Log(LogLevel.Information, Arg.Any<EventId>(), Arg.Is<object>(o => o != null && o.ToString()!.Contains("status changed")), null, Arg.Any<Func<object, Exception?, string>>());
        // Warning, not Error: a fault the listener does not recover from is rethrown onto the retry path and logged there with the attempt count, so logging it as an error here would duplicate it. A fault it does recover from is discarded, leaving this warning as the only record.
        _logger.Received().Log(LogLevel.Warning, Arg.Any<EventId>(), Arg.Is<object>(o => o != null && o.ToString()!.Contains("errored with")), Arg.Any<Exception>(), Arg.Any<Func<object, Exception?, string>>());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ExecuteAsync_GracefulHostStopWithoutSignal_LogsNoWarning(bool listenerThrows)
    {
        // ARRANGE
        _probe.ThrowIfOfflineAsync(Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);
        _tableDependency.StartAsync(Arg.Any<int>(), Arg.Any<int>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(callInfo => listenerThrows
                ? Task.Delay(Timeout.InfiniteTimeSpan, callInfo.Arg<CancellationToken>())
                : Task.Delay(Timeout.InfiniteTimeSpan, callInfo.Arg<CancellationToken>()).ContinueWith(_ => { }, TaskScheduler.Default));

        // ACT
        await _underTest.StartAsync(TestContext.Current.CancellationToken);
        await WaitUntilAsync(() => StartCount() > 0);
        await _underTest.StopAsync(TestContext.Current.CancellationToken);

        // ASSERT
        _logger.DidNotReceive().Log(LogLevel.Warning, Arg.Any<EventId>(), Arg.Any<object>(), Arg.Any<Exception?>(), Arg.Any<Func<object, Exception?, string>>());
        _logger.Received().Log(LogLevel.Information, Arg.Any<EventId>(), Arg.Is<object>(o => o != null && o.ToString()!.Contains("stopped for shutdown")), Arg.Any<Exception?>(), Arg.Any<Func<object, Exception?, string>>());
    }

    [Fact]
    public async Task DisposeAsync_DisposesTableDependency()
    {
        // ARRANGE
        _probe.ThrowIfOfflineAsync(Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);

        await _underTest.StartAsync(TestContext.Current.CancellationToken);
        await WaitUntilAsync(() => StartCount() > 0);

        // ACT
        await _underTest.DisposeAsync();

        // ASSERT
        await _tableDependency.Received()
            .DisposeAsync();
    }

    private async Task<Func<RecordChangedEventArgs<TestEntity>, Task>> StartAndCaptureOnChangedAsync()
    {
        Func<RecordChangedEventArgs<TestEntity>, Task>? onChanged = null;
        _probe.ThrowIfOfflineAsync(Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);
        _tableDependency.When(td => td.OnChangedAsync = Arg.Any<Func<RecordChangedEventArgs<TestEntity>, Task>>())
            .Do(callInfo => onChanged = callInfo.Arg<Func<RecordChangedEventArgs<TestEntity>, Task>>());

        await _underTest.StartAsync(TestContext.Current.CancellationToken);
        await WaitUntilAsync(() => onChanged is not null);

        return onChanged ?? throw new InvalidOperationException("OnChangedAsync was not assigned.");
    }

    private static RecordChangedEventArgs<TestEntity> NewChange()
        => new(ChangeType.Insert, new TestEntity()) { ChangeId = Guid.NewGuid() };

    /// <summary>Dispatches one receive's changes in order, stopping at the first throw as the listener does; true when the receive would commit.</summary>
    private static async Task<bool> ReceiveAsync(Func<RecordChangedEventArgs<TestEntity>, Task> onChanged, params RecordChangedEventArgs<TestEntity>[] changes)
    {
        foreach (var change in changes)
        {
            if (await Record.ExceptionAsync(() => onChanged(change)) is not null)
                return false;
        }

        return true;
    }

    private void AssertChangeSkipped(RecordChangedEventArgs<TestEntity> change, int times)
        => _logger.Received(times).Log(LogLevel.Critical, Arg.Any<EventId>(), Arg.Is<object>(o => o != null && o.ToString()!.Contains(change.ChangeId.ToString()!)), Arg.Any<Exception>(), Arg.Any<Func<object, Exception?, string>>());

    private void AssertNoChangeSkipped()
        => _logger.DidNotReceive().Log(LogLevel.Critical, Arg.Any<EventId>(), Arg.Any<object>(), Arg.Any<Exception>(), Arg.Any<Func<object, Exception?, string>>());

    private int StartCount()
        => _tableDependency.ReceivedCalls()
            .Count(c => c.GetMethodInfo().Name == nameof(ITableDependency<TestEntity>.StartAsync));

    /// <summary>True once the worker has given up - only the terminal fault message mentions the streak, the per-attempt ones do not.</summary>
    private bool GaveUp()
        => _health.Reason?.Contains("consecutive failures") is true;

    /// <summary>Polls instead of sleeping a fixed span, and fails here on timeout so a slow run is reported as the wait that ran out rather than as a misleading assertion later.</summary>
    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan? timeout = null, [CallerArgumentExpression(nameof(condition))] string? expression = null)
    {
        var startedAt = Stopwatch.GetTimestamp();
        var limit = timeout ?? TimeSpan.FromSeconds(15);

        while (!condition())
        {
            if (Stopwatch.GetElapsedTime(startedAt) > limit)
                throw new TimeoutException($"Timed out after {limit.TotalSeconds}s waiting for: {expression}");

            await Task.Delay(TimeSpan.FromMilliseconds(20), TestContext.Current.CancellationToken);
        }
    }
}