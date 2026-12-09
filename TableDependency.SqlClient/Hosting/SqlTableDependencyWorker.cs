using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using TableDependency.SqlClient.Base.Enums;
using TableDependency.SqlClient.Base.EventArgs;
using TableDependency.SqlClient.Base.Interfaces;

namespace TableDependency.SqlClient.Hosting;

/// <summary>
/// Background worker that keeps a <see cref="ITableDependency{T}"/> running: it verifies the database is reachable, builds and starts the listener, and retries on failure. After <see cref="MaxConsecutiveFailures"/> consecutive failures it escalates - a critical log and the injected <see cref="ITableDependencyWorkerHealth"/> faulted for manual intervention - and keeps retrying with a backoff capped at <see cref="MaxDelay"/>, unless <see cref="GiveUpAfterMaxConsecutiveFailures"/> asks it to stop.
/// A change whose handler keeps failing is never committed unhandled by default: it halts the listener and escalates. A worker may opt in, with <see cref="MaxChangeAttempts"/> and a durable <see cref="OnPoisonChangeAsync"/>, to set such a change aside and carry on.
/// The listener is meant to run until it is stopped, so every return that has not set <see cref="ITableDependency{T}.ShuttingDown"/> is a failure - including a clean one, which is how a listener that swallowed its own fault reports a dead wait loop. That gives the retry a single failure path, so nothing can restart without the <see cref="Delay"/> backoff.
/// A failure only resets the streak if the listener had reached <see cref="TableDependencyStatus.WaitingForNotification"/> and then stayed up longer than <see cref="Delay"/>. Connecting is therefore necessary but not sufficient: a listener that connects and dies straight back down still escalates, rather than resetting the streak every attempt and rebuilding Service Broker objects forever.
/// The injected <see cref="ITableDependencyWorkerHealth"/> is recovered on that same status rather than per attempt, so it reads "a listener is connected" - never getting one up leaves readiness failed for the whole retry cycle instead of flapping with the <see cref="Delay"/>.
/// Implementations supply <see cref="WorkerName"/> and <see cref="HandleChangeAsync"/>.
/// </summary>
public abstract class SqlTableDependencyWorker<TEntity>(
    ILogger logger,
    IHostApplicationLifetime lifetime,
    IServiceProvider serviceProvider,
    ISqlServerProbe probe,
    ITableDependencyBuilder<TEntity> builder,
    ITableDependencyWorkerHealth health) : BackgroundService, IAsyncDisposable where TEntity : class, new()
{
    private readonly IHostApplicationLifetime _lifetime = lifetime;
    private readonly ISqlServerProbe _probe = probe;
    private readonly ITableDependencyBuilder<TEntity> _builder = builder;
    private readonly ITableDependencyWorkerHealth _health = health;

    protected ILogger Logger { get; } = logger;

    protected IServiceProvider ServiceProvider { get; } = serviceProvider;

    public TimeSpan Delay { get; set; } = TimeSpan.FromMinutes(1);

    /// <summary>Consecutive failures (one per <see cref="Delay"/>) before the worker escalates - ~10 minutes at the defaults. A listener that connected and then stayed up longer than <see cref="Delay"/> resets the count; one that never connected, or that died back down inside that window, does not.</summary>
    public int MaxConsecutiveFailures { get; set; } = 10;

    /// <summary>Upper bound on the wait between attempts once the worker has escalated; the wait doubles from <see cref="Delay"/> per failure past <see cref="MaxConsecutiveFailures"/>.</summary>
    public TimeSpan MaxDelay { get; set; } = TimeSpan.FromMinutes(15);

    /// <summary>Stops the worker for good on escalation instead of retrying with backoff - the pre-11.1.1 behaviour.</summary>
    public bool GiveUpAfterMaxConsecutiveFailures { get; set; }

    /// <summary>Handler failures for one change (by <see cref="RecordChangedEventArgs{T}.ChangeId"/>) before it goes to <see cref="OnPoisonChangeAsync"/> and is committed. 0 (the default) never skips; a positive value requires the worker to override <see cref="OnPoisonChangeAsync"/>, or it fails to start.</summary>
    public int MaxChangeAttempts { get; set; }

    /// <summary>Human-readable worker name used in log and health messages.</summary>
    protected abstract string WorkerName { get; }

    /// <summary>Handles a change notification. Implementations resolve their own dependencies from <see cref="ServiceProvider"/>.</summary>
    protected abstract Task HandleChangeAsync(RecordChangedEventArgs<TEntity> e, CancellationToken ct);

    /// <summary>Called when the listener reports a status change. Override to customise; the default logs it.</summary>
    protected virtual Task OnStatusChangedAsync(StatusChangedEventArgs e)
    {
        Logger.LogInformation("Table dependency status changed {Status}", e.Status);
        return Task.CompletedTask;
    }

    /// <summary>Called when the listener reports an exception. Override to customise; the default logs it at warning - a fault the listener does not recover from is rethrown onto the retry path and logged there as an error with the attempt count, so logging it as an error here would double-count every listener death. A fault it does recover from is discarded, leaving this the only record of it.</summary>
    protected virtual Task OnExceptionAsync(ExceptionEventArgs e)
    {
        Logger.LogWarning(e.Exception, "Table dependency errored with {Message}", e.Message);
        return Task.CompletedTask;
    }

    /// <summary>Called once a change has failed <see cref="MaxChangeAttempts"/> times; it must store the change durably before returning, because on return the change is committed and never delivered again. Throwing keeps the change on the queue. The base only logs it as critical, so enabling skipping requires an override.</summary>
    protected virtual Task OnPoisonChangeAsync(RecordChangedEventArgs<TEntity> e, Exception exception, int attempts, CancellationToken ct)
    {
        Logger.LogCritical(exception, "{Worker} skipped change {ChangeId} ({ChangeType}) after {Attempts} failed attempts; it will not be delivered again.", WorkerName, e.ChangeId, e.ChangeType, attempts);
        return Task.CompletedTask;
    }

    private ITableDependency<TEntity>? _tableDependency;

    /// <summary>How many change ids the poison tracking remembers before forgetting the oldest.</summary>
    internal const int TrackedChangeLimit = 1024;

    // Kept per change, and skips remembered, because a rollback redelivers the whole receive: a change skipped earlier in it comes back too.
    private readonly Dictionary<Guid, int> _changeAttempts = [];
    private readonly HashSet<Guid> _skippedChanges = [];
    private readonly Queue<Guid> _trackedChanges = new();

    private async Task DispatchChangeAsync(RecordChangedEventArgs<TEntity> e, CancellationToken ct)
    {
        if (e.ChangeId is { } skippedId && _skippedChanges.Contains(skippedId))
        {
            Logger.LogWarning("{Worker} acknowledged skipped change {ChangeId} again after a rollback redelivered it.", WorkerName, skippedId);
            return;
        }

        try
        {
            await HandleChangeAsync(e, ct);
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && ct.IsCancellationRequested) && MaxChangeAttempts > 0 && e.ChangeId is { } changeId)
        {
            var attempts = _changeAttempts.GetValueOrDefault(changeId) + 1;
            if (attempts is 1)
                Track(changeId);

            _changeAttempts[changeId] = attempts;
            if (attempts < MaxChangeAttempts)
                throw;

            // Marked skipped only once the hook returns, so a hook that throws leaves the change to be delivered and offered again.
            await OnPoisonChangeAsync(e, ex, attempts, ct);
            _changeAttempts.Remove(changeId);
            _skippedChanges.Add(changeId);
            return;
        }

        if (e.ChangeId is { } handledId)
            _changeAttempts.Remove(handledId);
    }

    private bool OverridesPoisonHook()
        => GetType().GetMethod(nameof(OnPoisonChangeAsync), System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)?.DeclaringType != typeof(SqlTableDependencyWorker<TEntity>);

    private void Track(Guid changeId)
    {
        _trackedChanges.Enqueue(changeId);
        while (_trackedChanges.Count > TrackedChangeLimit)
        {
            var oldest = _trackedChanges.Dequeue();
            _changeAttempts.Remove(oldest);
            _skippedChanges.Remove(oldest);
        }
    }

    /// <summary>Wait before the next attempt: <see cref="Delay"/> until escalation, then doubling per further failure up to <see cref="MaxDelay"/>, less up to 20% jitter so several workers do not retry in step.</summary>
    internal TimeSpan RetryDelay(int consecutiveFailures)
    {
        var escalations = consecutiveFailures - MaxConsecutiveFailures;
        if (escalations < 0)
            return Delay;

        var backoff = Delay * Math.Pow(2, Math.Min(escalations + 1, 30));
        var capped = backoff > MaxDelay ? MaxDelay : backoff;
        return capped * (1 - Random.Shared.NextDouble() * 0.2);
    }

    // Checked here rather than in ExecuteAsync, which BackgroundService runs on a background thread, so a bad configuration fails the host's start instead of a running task.
    public override Task StartAsync(CancellationToken cancellationToken)
    {
        if (MaxChangeAttempts > 0 && !OverridesPoisonHook())
            throw new InvalidOperationException($"{WorkerName} sets MaxChangeAttempts to {MaxChangeAttempts} but does not override OnPoisonChangeAsync. A skipped change is committed and never delivered again, so the hook must store it durably first.");

        return base.StartAsync(cancellationToken);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken, _lifetime.ApplicationStopping, _lifetime.ApplicationStopped);
        var ct = cts.Token;

        var consecutiveFailures = 0;

        while (!ct.IsCancellationRequested)
        {
            // Both are written by the listener's callback thread and read once StartAsync has completed; awaiting the listener (waitForStop: true, so the callbacks complete before the returned task does) orders those writes before the reads.
            Exception? listenerFault = null;
            long? connectedAt = null;

            try
            {
                await _probe.ThrowIfOfflineAsync(ct);

                var tableDependency = _tableDependency = await _builder.BuildAsync(Logger, ct);
                tableDependency.OnChangedAsync = e => DispatchChangeAsync(e, ct);
                tableDependency.OnStatusChangedAsync = async e =>
                {
                    // WaitingForNotification, not Started: Started is raised before the connection is opened, so it says nothing about whether the listener came up. Timestamped rather than counted as a recovery outright, so the catch below can tell a listener that stayed up from one that dropped straight back out.
                    // A re-established connection also makes any earlier fault stale - the listener only faults terminally today, but an implementation that recovers must not have its old exception reported as the cause of a later stop.
                    if (e.Status is TableDependencyStatus.WaitingForNotification)
                    {
                        connectedAt = Stopwatch.GetTimestamp();
                        listenerFault = null;

                        // Recovered here rather than before StartAsync, which would clear the previous attempt's fault at the top of the next one and leave /health reading healthy throughout a crash loop. Tying it to the connection means health only says healthy while one was actually established.
                        _health.Recover();
                    }

                    await OnStatusChangedAsync(e);
                };
                tableDependency.OnExceptionAsync = async e =>
                {
                    // ExceptionEventArgs.Exception is nullable; falling back to the message keeps a null one from hiding the fault and making a dead listener look like a clean stop.
                    listenerFault = e.Exception ?? new InvalidOperationException(e.Message);
                    await OnExceptionAsync(e);
                };

                await tableDependency.StartAsync(waitForStop: true, ct: ct);

                // ShuttingDown is read here, before the finally disposes and clears the listener. Anything else is a failure and goes down the one retry path below - the listener raises OnException and returns normally when its own wait loop dies, so a clean return is not proof of a clean stop, and a return with no fault at all still means it is no longer listening.
                // A token cancel (Windows service, IIS, IHost.StopAsync) is a clean stop too; only a signal latches ShuttingDown.
                if (tableDependency.ShuttingDown is not true && !ct.IsCancellationRequested)
                    ExceptionDispatchInfo.Throw(listenerFault ?? new InvalidOperationException($"{WorkerName} listener stopped without reporting an error."));

                // Restarting here would rebuild Service Broker objects while the host is going away, and the linked token has not necessarily been cancelled yet.
                Logger.LogInformation("{Worker} listener stopped for shutdown; not restarting.", WorkerName);
                break;
            }
            catch (Exception ex)
            {
                if (ex is OperationCanceledException && ct.IsCancellationRequested)
                {
                    Logger.LogInformation("{Worker} listener stopped for shutdown; not restarting.", WorkerName);
                    break;
                }

                if (ct.IsCancellationRequested || _tableDependency?.ShuttingDown is true)
                {
                    // Same message as the clean-return path above, so shutdown reads the same in the logs whether or not the listener threw on its way out.
                    Logger.LogWarning(ex, "{Worker} listener stopped for shutdown; not restarting.", WorkerName);
                    break;
                }

                // A listener that connected and then held the connection for longer than the retry delay counts as a genuine recovery. Connecting alone does not: a listener that drops straight back out - a non-persisted one on an unusable Service Broker queue, say - would otherwise reset the streak every attempt and never escalate.
                if (connectedAt is { } establishedAt && Stopwatch.GetElapsedTime(establishedAt) >= Delay)
                    consecutiveFailures = 0;

                var retryDelay = RetryDelay(++consecutiveFailures);

                if (consecutiveFailures >= MaxConsecutiveFailures && GiveUpAfterMaxConsecutiveFailures)
                {
                    Logger.LogCritical(ex, "{Worker} gave up after {Failures} consecutive failures; manual intervention required.", WorkerName, consecutiveFailures);
                    _health.Fault($"{WorkerName} stopped after {consecutiveFailures} consecutive failures; manual intervention required. Last error: {ex.Message}");
                    break;
                }

                if (consecutiveFailures >= MaxConsecutiveFailures)
                {
                    // Critical once, on crossing the threshold, so an alert fires once per outage rather than on every backed-off retry.
                    if (consecutiveFailures == MaxConsecutiveFailures)
                        Logger.LogCritical(ex, "{Worker} has failed {Failures} consecutive times; manual intervention required. Retrying in {Delay}.", WorkerName, consecutiveFailures, retryDelay);
                    else
                        Logger.LogError(ex, "Error in {Worker} ({Failures} consecutive failures); retrying in {Delay}.", WorkerName, consecutiveFailures, retryDelay);

                    _health.Fault($"{WorkerName} has failed {consecutiveFailures} consecutive times; manual intervention required. Retrying in {retryDelay}. Last error: {ex.Message}");
                }
                else
                {
                    Logger.LogError(ex, "Error in {Worker} (attempt {Attempt} of {Max}); retrying in {Delay}.", WorkerName, consecutiveFailures, MaxConsecutiveFailures, retryDelay);
                    _health.Fault($"Error in {WorkerName} (attempt {consecutiveFailures} of {MaxConsecutiveFailures}); retrying in {retryDelay}.");
                }

                // Released before the wait rather than after it, so a failed listener does not hold its connection and handlers through the delay.
                await DisposeListenerAsync();
                await Task.Delay(retryDelay, ct).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
            finally
            {
                await DisposeListenerAsync();
            }
        }
    }

    // Exchanged so ExecuteAsync's finally and a host DisposeAsync racing it after a shutdown timeout never dispose the same listener twice.
    private async ValueTask DisposeListenerAsync()
    {
        if (Interlocked.Exchange(ref _tableDependency, null) is { } tableDependency)
            await tableDependency.DisposeAsync();
    }

    public async ValueTask DisposeAsync()
    {
        await DisposeListenerAsync();
        base.Dispose();
    }
}