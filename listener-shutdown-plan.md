# Reproduce and fix delayed listener shutdown

Status: ready for evidence-driven reproduction. Planning only; no library fix has been made.

## Intent

The maintainer requested: write a test based on recorded evidence, observe that test fail, then fix the cause. Do not start with a speculative shutdown workaround. Do not change SlopGateway's dependency until this repository's regression is proved and fixed.

## Observed evidence, 2026-11-27

- Consumer: `C:/repos/SlopGateway`, using `Rix.SqlTableDependency` 11.0.1, .NET SDK 11.0.100 on Windows. The gateway uses SQL Server 2025 Testcontainers through its existing WSL Docker relay. Its build enables runtime async.
- Command: `dotnet dotnet-coverage collect "dotnet test --solution SlopGateway.slnx --no-build" -f cobertura -o coverage/admin-detail.xml`, with `CI=true`.
- The SQL Server test process was PID 31684. Other suites finished while it remained alive. The suite ultimately passed all 83 tests in 23 minutes 49.682 seconds. This was a long delay, not a proved permanent deadlock. The whole suite duration is not the duration of one disposal.
- A managed heap snapshot taken during the delay identified the sole running xUnit test as `SlopGateway.Infrastructure.SqlServer.Tests.Live.SqlLiveInfrastructureServiceTests.ListenAsync_HubListener_HearsItsTableWithoutPersistentObjects`.
- Its async chain was:

  ```text
  Task<Microsoft.Data.SqlClient.SqlDataReader>
    SqlConnection.<RegisterForConnectionCloseNotification>b__240_0
      UnwrapPromise<SqlDataReader>
        SqlTableDependency<ExpandoObject>.WaitForNotificationsAsync
          SqlTableDependency<ExpandoObject>.StopAsync
            SqlTableDependency<ExpandoObject>.DisposeAsync
  ```

- At inspection, `sys.dm_exec_requests` showed no active user request corresponding to the listener. The query excluded its own session and returned background work only. This does not prove the client-side read or cancellation had completed.
- The consumer test starts a non-persisted hub listener, inserts one row, waits for the callback to deliver it through a channel, then exits `await using`. The callback has completed its channel write before disposal starts. The test subsequently checks that the table trigger was removed. Source: `C:/repos/SlopGateway/tests/infrastructure/SlopGateway.Infrastructure.SqlServer.Tests/Live/SqlLiveInfrastructureServiceTests.cs`.
- The consumer wrapper's `SqlChangeListener.DisposeAsync` directly awaits the dependency's `DisposeAsync`; it adds no shutdown timeout or retry.

Local diagnostics: `C:/Users/Admin/AppData/Local/Temp/slop-admin-detail-gate/sql-stacks.txt`, `async.txt`, and `stdout.log`. These are temporary supporting files; the relevant evidence is recorded above. The accompanying `sql.dmp` contains process memory and may contain credentials: never commit, upload, or include it in test artifacts.

## Orientation and competing explanations

`TableDependency.SqlClient/SqlTableDependency.cs`: `StopAsync` cancels `_cancellationTokenSource` and awaits `_task`; `DisposeAsync` awaits `StopAsync`. The receive loop creates a linked receive token, uses `CommandTimeout = 0`, and passes cancellation into `ExecuteReaderAsync` and subsequent reads. Inspect the complete receive-token lifetime and reader/connection disposal sequence before changing them.

Existing tests under `TableDependency.SqlClient.Test/Features/Lifecycle/`: `StopAsyncWaitsForInFlightHandlerTest`, `PersistedWaitForStopCancellationDoesNotEscapeTest`, `CancellationTokenTest`, `TaskCancellationTest`, and `StopAndStartTest`.

Possibilities to distinguish: cancellation racing receive startup; a completed SQL receive whose client continuation is delayed; SqlClient cancellation/connection-close interaction; and a coverage/runtime-async interaction. The stack locates the wait but does not establish which explanation is correct. Preserve the existing contract that stopping waits for an in-flight subscriber to finish.

## Phase 1: reproduce and observe red

1. Read AGENTS.md and the lifecycle tests. Record this clone's SHA and compare its implementation with consumer package 11.0.1. Confirm that the relevant source and SqlClient versions match before drawing conclusions from a passing local test.
2. Add `StopAfterNotificationTest` beside the lifecycle tests. Use the real SQL Server fixture, a unique table, and a non-persisted `SqlTableDependency<ExpandoObject>`. Follow the consumer sequence: start, insert, await one completed callback, then immediately stop/dispose while another receive can begin.
3. Synchronize using explicit observations of receive entry/callback completion, rather than an arbitrary delay. If the race requires a particular point between token registration and command execution, add the smallest internal test seam for that point, with no public configuration option. Hold and release the exact operation established by investigation. Do not replace the real receive with a copied SQL batch or a fake that hangs regardless of library behavior.
4. Bound the test's observation of disposal with a generous short deadline, for example ten seconds. That deadline belongs to the regression assertion, not a new production timeout. A callback must already be complete, so this test measures receiver shutdown rather than subscriber duration. Ensure a failing test cleans up its own connection/listener and objects without waiting forever or masking the failure.
5. Run only the new test first, with the consumer's runtime-async configuration and coverage collector. Also run it without coverage to identify whether instrumentation is necessary. Repeat only to characterize the race, not to obtain a green run. Record the command, failed assertion, receive/cancel/dispose ordering and stack in this plan.
6. If it passes, do not claim reproduction. Refine the synchronization from evidence, compare the exact packaged source, and reproduce the consumer sequence under the same conditions. No production change until the new test fails because of the observed delayed shutdown.

## Phase 2: fix the demonstrated cause

1. Implement the smallest fix at the receive/cancellation ownership boundary established by the red test. Cancellation must unblock the outstanding receive, and teardown must still await the worker and any active subscriber before releasing resources.
2. Do not use fire-and-forget disposal, `Task.WhenAny` to abandon the worker, retries until green, a larger test deadline, or an exception-swallowing shutdown catch. Do not disable runtime async or coverage to make the test pass.
3. Run the unchanged regression and observe green under the same conditions that produced red. Verify trigger/queue/service cleanup for non-persisted listeners and retention for persisted listeners. Verify no post-disposal callbacks and that genuine operational failures still surface.
4. Run the related lifecycle tests listed above, including in-flight-handler waiting, cancellation classification, restart and persisted shutdown. Follow this repository's instruction to run affected tests rather than its entire 20-minute suite. Use real Testcontainers on this machine: gateway tests successfully started Linux SQL Server containers, so the older AGENTS.md claim that Docker here only runs Windows containers must be verified rather than assumed.
5. Build both library target frameworks. Record the red and green commands/results, update the relevant guidance, and commit the regression and fix as reviewable steps. No package publish or consumer dependency update without authorization.

## Acceptance

A real regression fails on the original code at the demonstrated cancellation/receive boundary, then passes unchanged with the fix, with and without the instrumentation needed for reproduction. Stopping still waits for active handlers, leaves no running receive or callbacks behind, honors persisted-object ownership, and preserves error reporting. A passing test without a reproduced failure is investigation progress, not completion.