# Monitor and receive notifications on record table change
![License](https://img.shields.io/badge/License-MIT-red.svg) ![SQL Server](https://img.shields.io/badge/SQL%20Server-%3E%3D2008R2-green.svg) ![.NET](https://img.shields.io/badge/.NET%20-%3E%3D%2010.0.0-blue.svg) [![NuGet Badge](https://img.shields.io/nuget/v/Rix.SqlTableDependency?label=NuGet&color=purple)](https://www.nuget.org/packages/Rix.SqlTableDependency/) [![aislop](https://badges.scanaislop.com/score/Rix-Group/monitor-table-change-with-sqltabledependency.svg)](https://scanaislop.com/Rix-Group/monitor-table-change-with-sqltabledependency)

**SqlTableDependency** is a high-level C# component used to audit, monitor and receive notifications on SQL Server's record table changes. 

For any record table change, as insert, update or delete operation, a notification **containing values for the record changed** is delivered to SqlTableDependency. This notification contains insert, update or delete record values.

![ ](img/Workflow-min.png)

This **table record tracking change** system has the advantage to avoid a select to retrieve updated table record, because the updated table values record is delivered by notification.

This is a fork of [IsNemoEqualTrue/monitor-table-change-with-sqltabledependency](https://github.com/IsNemoEqualTrue/monitor-table-change-with-sqltabledependency), introducing .NET 10+ support, async methods, builder pattern, and persistent objects.

The package is available via NuGet https://www.nuget.org/packages/Rix.SqlTableDependency.

## Get record table change
If we want **get alert on record table change** without paying attention to the underlying SQL Server infrastructure then SqlTableDependency's record table change notifications will do that for us. Using notifications, an application can **detect table record change** saving us from having to continuously re-query the database to get new values. For any record table change, SqlTableDependency's event handler gets a notification containing modified table record values as well as the INSERT, UPDATE, DELETE operation type executed on database table.

As example, let's assume we are interested to receive record table changes for the following database table:

![ ](img/rsz_table.png)

Start by installing SqlTableDependency.

We now define a C# model mapping table columns we are interested. These properties will be populated with the values resulting from any INSERT, DELETE or UPDATE record table change operation. We do not need to specify all table columns but just the ones we are interested in.

```C#
public class Customer
{
 public int Id { get; set; }
 public string Name { get; set; }
 public string Surname { get; set; }
}
```

Now create a SqlTableDependency instance passing the connection string and  create an event handler for SqlTableDependency's OnChanged event.

```C#
public static class Program
{
    private static string _connectionString = "data source=.; initial catalog=MyDB; integrated security=True";
   
    public static void Main()
    {
        await using var dep = await SqlTableDependency<Customer>.CreateSqlTableDependencyAsync(_connectionString));
        dep.OnChanged += OnChanged;
        await dep.StartAsync();

        Console.WriteLine("Press a key to exit");
        Console.ReadKey();
    }

    public static void OnChanged(RecordChangedEventArgs<Customer> e)
    {
        var changedEntity = e.Entity;

        Console.WriteLine("DML operation: " + e.ChangeType);
        Console.WriteLine("ID: " + changedEntity.Id);
        Console.WriteLine("Name: " + changedEntity.Name);
        Console.WriteLine("Surname: " + changedEntity.Surname);
    }
}
```

Done! Now you are ready to receive record table change notifications.

### Monitor record table change examples and use cases

#### Code First Data Annotations to map model with database table
```C#
[Table("Items", Schema = "Transaction")]
public class Item
{
    public Guid TransactionItemId { get; set; }

    [Column("Description")]
    public string Desc { get; set; }
}
```

#### Explicit database table name
```C#
await using var dep = await SqlTableDependency<Customer>.CreateSqlTableDependencyAsync(
    connectionString,
    schemaName: "dbo",
    tableName: "Customers");
```

#### Custom map between model property and table column using ModelToTableMapper<T>
```C#
var mapper = new ModelToTableMapper<Customer>()
    .AddMapping(c => c.Name, "First Name")
    .AddMapping(c => c.Surname, "Last Name");

await using var dep = await SqlTableDependency<Customer>.CreateSqlTableDependencyAsync(
    connectionString,
    mapper: mapper);
```

#### Specify for which properties we want receive notification using UpdateOfModel<T> mapper
```C#
var updateOfModel = new UpdateOfModel<Customer>();
updateOfModel.Add(i => i.Name);

await using var dep = await SqlTableDependency<Customer>.CreateSqlTableDependencyAsync(
    connectionString,
    updateOf: updateOfModel);
```

#### Filter notification by change type
```C#
await using var dep = await SqlTableDependency<Customer>.CreateSqlTableDependencyAsync(
    connectionString,
    notifyOn: NotifyOn.Insert);
```

#### Handle events
```C#
await using var dep = await SqlTableDependency<Customer>.CreateSqlTableDependencyAsync(
    connectionString);

dep.OnChanged += OnChanged;
dep.OnException += OnException;
dep.OnStatusChanged += OnStatusChanged;

public void OnChanged(RecordChangedEventArgs<Customer> e)
    => _ = e.Entity;

private void OnException(ExceptionEventArgs e)
    => _ = e.Exception;

private void OnStatusChanged(StatusChangedEventArgs e)
    => _ = e.Status
```

#### Handle async events
```C#
await using var dep = await SqlTableDependency<Customer>.CreateSqlTableDependencyAsync(
    connectionString);

dep.OnChangedAsync = OnChangedAsync;
dep.OnExceptionAsync = OnExceptionAsync;
dep.OnStatusChangedAsync = OnStatusChangedAsync;

public async Task OnChangedAsync(RecordChangedEventArgs<Customer> e)
    => _ = e.Entity;

private async Task OnExceptionAsync(ExceptionEventArgs e)
    => _ = e.Exception;

private async Task OnStatusChangedAsync(StatusChangedEventArgs e)
    => _ = e.Status
```

#### Read changes as a stream
`ReadChangesAsync` (namespace `TableDependency.SqlClient.Streaming`) turns the listener into an `IAsyncEnumerable`. Call it before `StartAsync`. The listener waits for the loop body: a change counts as handled only when the loop asks for the next one, so a persisted listener still commits only what you processed. Leaving the loop early fails the change in hand; the listener stops with `StopDueToError`, and a persisted listener redelivers that change on its next start. The stream ends when the listener stops, when `StartAsync` fails, or when the listener is disposed. Several streams can share one listener; closing one doesn't affect the others. Once every stream has closed, a change with no reader (and no `OnChangedAsync` of yours to go to) is refused, never committed unread: the listener stops with `StopDueToError`, and a persisted listener redelivers that change on its next start. Don't `await StopAsync()` inside the loop body: the stop waits for the change you are holding.
```C#
var changes = dep.ReadChangesAsync(ct);
await dep.StartAsync(ct: ct);

await foreach (var change in changes)
    await HandleAsync(change.Entity, ct);
```

`ReadChangeBatchesAsync(maxCount, maxWait)` hands out lists of up to `maxCount` changes. Each list is sent once it is full, or `maxWait` after the batch starts collecting (`Timeout.InfiniteTimeSpan` batches by count only). To fill a batch it has to accept changes before you process them, so a persisted listener commits buffered changes early: a change still in the buffer when the process dies is lost. Cancelling the stream's token hands over every buffered change as final batches before the loop throws `OperationCanceledException`; leaving the loop with `break` drops them, so cancel instead if you need them. When the buffer holds `maxCount` changes, the listener waits.
```C#
await foreach (var batch in dep.ReadChangeBatchesAsync(50, TimeSpan.FromSeconds(1), ct))
    await RefreshCacheAsync(batch.Select(c => c.Entity.Id), ct);
```

#### Logging with ILogger
```C#
await using var dep = await SqlTableDependency<Customer>.CreateSqlTableDependencyAsync(
    connectionString,
    logger: logger);
```

#### Notify every update, even when no mapped column changed
By default an update is notified only when a mapped column changed. So a model that maps only the key never hears about updates, because the key doesn't change. Set `NotifyOnUnmappedChanges = true` (on the listener before `StartAsync`, or on a builder) to be notified of every updated row. Then you can re-read the row yourself:
```C#
public class CustomerKey { public int Id { get; set; } }

await using var dep = await SqlTableDependency<CustomerKey>.CreateSqlTableDependencyAsync(
    connectionString,
    tableName: "Customers");
dep.NotifyOnUnmappedChanges = true;
```

#### Include old values
```C#
await using var dep = await SqlTableDependency<Customer>.CreateSqlTableDependencyAsync(
    connectionString,
    includeOldEntity: true);

dep.OnChanged += OnChanged;

public void OnChanged(RecordChangedEventArgs<Customer> e)
{
    var changedEntity = e.Entity;
    Console.WriteLine("DML operation: " + e.ChangeType);
    Console.WriteLine("ID: " + changedEntity.Id);
    Console.WriteLine("Name: " + changedEntity.Name);
    Console.WriteLine("Surname: " + changedEntity.Surname);

    if (e.OldEntity is { } oldEntity)
    {
        Console.WriteLine("Old ID: " + oldEntity.Id);
        Console.WriteLine("Old Name: " + oldEntity.Name);
        Console.WriteLine("Old Surname: " + oldEntity.Surname);
    }
}
```
`OldEntity` is set only for updates, and is null when the old row can't be identified: a statement that updates several rows and assigns a key column (e.g. `SET Id = Id + 1`). SQL Server gives no way to tell which old row became which new one then, so no old values are reported rather than another row's. A single-row update that changes the key keeps its old values. A statement that assigns the key to itself (`SET Id = Id`) counts as assigning it.

#### Apply filter with LINQ expression
```C#
ITableDependencyFilter filter = new SqlTableDependencyFilter<Customer>(p => p.Name == "Josh");
await using var dep = await SqlTableDependency<Customer>.CreateSqlTableDependencyAsync(
    connectionString,
    filter: filter);
```

#### Apply filter with custom SQL
```C#
public class CustomSqlTableDependencyFilter(string name) : ITableDependencyFilter
{
    public string Translate()
        => $"[Name] = {name}"
}

#### Persist SQL objects and pickup missed events
```C#
await using var dep = await SqlTableDependency<Customer>.CreateSqlTableDependencyAsync(
    connectionString,
    persistentId: "persistent");
```

A persisted listener delivers each change at least once. Its receive is committed only after the change has been dispatched, so a stop, a dropped connection or a crash puts undelivered changes back on the queue for the next listener with the same `persistentId`, and a subscriber that throws gets the same change again after restart. A change can therefore arrive twice; deduplicate with `e.ChangeId`, a `Guid` the trigger gives each changed row that stays the same on every redelivery (null for a change queued by a trigger created before 11.0.4; the next `StartAsync` upgrades the trigger).

**Changing the model of a persisted listener.** You can add or remove mapped columns and redeploy with the same `persistentId`. Changes made while the old build was stopped are still delivered to the new one: a removed column is skipped, and an added column arrives with its default value. Each model gets its own contract (`{prefix}_v{hash}`). The old contract stays bound to the receiver queue until its notifications are delivered, and the next `StartAsync` after that removes it. Releases before 11.0.5 kept a single contract, so a model change made every write to the table fail with `message type ... is not part of the service contract`.

**SQL Server restarts.** A persisted listener rides through a SQL Server restart or failover. It reports `Reconnecting`, reconnects with backoff for up to `ReconnectTimeout` (30 minutes by default), and then delivers the changes made in the meantime.

**Retiring a persisted listener.** Stopping a persisted listener leaves its trigger on the table and keeps queueing every change. When you stop using it for good, call `DropDatabaseObjectsAsync()`. While the listener is stopped, its trigger also depends on its broker objects: if someone drops the contract or the sender service, or drops a mapped column from the table, writes to the table fail until the listener starts again and repairs them. The library chooses that over silently losing a notification.

#### Get all columns of a table with ExpandoObject
```C#
await using var dep = await SqlTableDependency<ExpandoObject>.CreateSqlTableDependencyAsync(
    connectionString);
```

#### Wait until cancellation or error
```C#
await using var dep = await SqlTableDependency<Customer>.CreateSqlTableDependencyAsync(
    connectionString);
dep.OnChanged += _ => { };
await dep.StartAsync(waitForStop: true, ct: ct);
``` 

#### Monitoring and self-healing
A listener can outlive the objects it depends on: a snapshot revert or restore, or someone dropping or disabling the trigger, a queue, a service or the activation procedure.
Two mechanisms recover without restarting the process:

- **Reconnect.** If the listener's receive fails (killed session, failover, a broker object missing under it), it reports `TableDependencyStatus.Reconnecting`, backs off 1s doubling to 60s, repairs objects and resumes. After `ReconnectTimeout` (default 30 minutes; `TimeSpan.Zero` restores the old immediate stop; `Timeout.InfiniteTimeSpan` never gives up) it stops with `OnException` + `StopDueToError` as before. A fault thrown by your own handler is never retried.
- **Heartbeat check.** The library does not poll. Call `CheckDatabaseObjectsAsync` from your heartbeat. It reports missing or disabled objects and, while `AutoRepair` is `true` (the default) and the listener is running, rebuilds them. It never repairs after `StopAsync`.

```C#
var health = await dependency.CheckDatabaseObjectsAsync(ct);
if (!health.IsHealthy)
    logger.LogError("Listener unhealthy: {Issues} (still broken: {Remaining}) {Error}", health.Issues, health.Remaining, health.RepairError);
```

Object repair needs no rights beyond those `StartAsync` already checks. If Service Broker is disabled (typical after a restore or snapshot revert), repair re-enables it, but only when the principal holds `ALTER` on the database. It uses `ENABLE_BROKER WITH NO_WAIT`, so it never kills other sessions: if anyone else is connected it fails, reports `RepairError`, and the next attempt tries again. If the database is a restored copy whose broker ID is already in use (error 9772), it falls back to `NEW_BROKER`, which ends every conversation in that database. Without `ALTER`, the broker shows up in `Remaining` with a `ServiceBrokerNotEnabledException` until someone enables it. The objects are rebuilt either way.

#### Create a builder that can be used with dependency injection
```C#
internal class MyBuilder
    : SqlTableDependencyBuilder<Customer>
{
    public MyBuilder(IOptions<ConnectionStrings> connectionStrings)
        : base(connectionStrings.Value.Vensis)
    {
        PersistentId = nameof(MyBuilder);
        // You can set every configure async option here
    }
}

services.AddTransient<ITableDependencyBuilder<Customer>, MyBuilder>();
services.AddTransient<MyService>();

internal class MyService(ILogger<MyService> logger, ITableDependencyBuilder<Customer> builder)
{
    private readonly ILogger<MyService> _logger = logger;
    private readonly ITableDependencyBuilder<Customer> _builder = builder;

    public async Task DoWork(CancellationToken ct)
    {
        await using var dep = await _builder.BuildAsync(_logger, ct);
        dep.OnChanged += _ => { };
        await dep.StartAsync(ct: ct);
    }
}
```

#### Run a listener as a hosted service
The `TableDependency.SqlClient.Hosting` namespace includes `SqlTableDependencyWorker<T>`, a `BackgroundService` that keeps a listener running: it checks the database is reachable through an `ISqlServerProbe`, builds and starts the listener from your `ITableDependencyBuilder<T>`, retries with a delay when it stops, and after `MaxConsecutiveFailures` failures escalates: one critical log, and `ITableDependencyWorkerHealth` faulted for manual intervention. It then keeps retrying, doubling the wait from `Delay` up to `MaxDelay` (15 minutes by default) with up to 20% jitter, so a long database outage does not leave the worker stopped once the database is back; set `GiveUpAfterMaxConsecutiveFailures` to stop for good instead. A failure only resets the count once the listener has reached `WaitingForNotification` and stayed up longer than `Delay`, so a listener that connects and drops straight back out still escalates.

A handler that throws rolls the change back, and a persisted listener delivers it again. By default (`MaxChangeAttempts = 0`) that repeats for as long as the handler fails: a change that can never be handled halts every change behind it, the worker escalates, and nothing is lost - a human fixes the handler or the row and the queue drains. A worker that would rather set such a change aside opts in: set `MaxChangeAttempts`, and override `OnPoisonChangeAsync` to store the change durably (a table, a dead-letter queue) before returning, because on return the change is committed and never delivered again. A worker that sets `MaxChangeAttempts` without overriding the hook fails at `StartAsync`. Throw from the hook to keep the change on the queue. Keep `MaxChangeAttempts` below `MaxConsecutiveFailures`, so a poison change is set aside before it escalates the worker. A change with no `ChangeId` (queued by a trigger older than 11.0.4) is never skipped. Counts and skips are held in memory for the most recent 1024 changes, so a restart starts them again. A rollback also redelivers any change already skipped in the same receive; the worker acknowledges it again without calling the handler or the hook.

```C#
internal sealed class CustomerWorker(
    ILogger<CustomerWorker> logger,
    IHostApplicationLifetime lifetime,
    IServiceProvider serviceProvider,
    ISqlServerProbe probe,
    ITableDependencyBuilder<Customer> builder,
    TableDependencyWorkerHealth health)
    : SqlTableDependencyWorker<Customer>(logger, lifetime, serviceProvider, probe, builder, health)
{
    protected override string WorkerName => "Customer listener";

    protected override Task HandleChangeAsync(RecordChangedEventArgs<Customer> e, CancellationToken ct)
        => Task.CompletedTask;
}

services.AddSingleton<ISqlServerProbe>(new SqlConnectionProbe(connectionString)); // or your own probe
services.AddSingleton<TableDependencyWorkerHealth>();
services.AddHealthChecks().AddCheck<TableDependencyWorkerHealth>("customer-listener");
services.AddHostedService<CustomerWorker>();
```

## Entity Framework Core

`Rix.SqlTableDependency.EntityFrameworkCore` listens to an entity's table as the `DbContext` model maps it, and hands each change over as that entity. Schema, table, columns and value converters all come from the model, so there is no listener model or mapper to keep in step with it.

```C#
using TableDependency.SqlClient.EntityFrameworkCore.Changes;      // EntityChange, IEntityChangeHandler
using TableDependency.SqlClient.EntityFrameworkCore.Extensions;   // HasTableDependencyTrigger, AddEntityChangeListener, options

// OnModelCreating: the listener puts a trigger on the table, so EF must know (SQL Server refuses EF's OUTPUT clause on a table with an undeclared trigger).
modelBuilder.Entity<Order>().HasTableDependencyTrigger();

// Startup
services.AddDbContext<ShopContext>(o => o.UseSqlServer(connectionString));
services.AddEntityChangeListener<ShopContext>(listener => listener
    .Listen<Order, OrderChangeHandler>()                                   // tracked (the default)
    .Listen<Customer, CustomerChangeHandler>(o => o.Tracking = false));    // plain entities, no DbContext

internal sealed class OrderChangeHandler(ShopContext db) : IEntityChangeHandler<Order>
{
    public async Task HandleAsync(EntityChange<Order> change, CancellationToken ct)
    {
        if (change.Kind is EntityChangeKind.Modified && change.ModifiedProperties!.Any(p => p.Name == nameof(Order.Status)))
        {
            change.Entity.StatusSeenAt = DateTime.UtcNow;   // change.Entry is Unchanged, so only this column is written
            await db.SaveChangesAsync(ct);                  // db is change.Context: one DI scope per change
        }
    }
}
```

- **Tracking is on by default.** Each change gets a DI scope of its own, and the changed row is attached to that scope's `DbContext` (`AddDbContext`), or one from `IDbContextFactory<TContext>`, as **Unchanged**: it is the row as the database now holds it, as a tracking query would return it. What happened to it is on the `EntityChange`: `Kind` (`Added`, `Modified`, `Deleted`), `Original` and `OriginalValues` before an update, and `ModifiedProperties`, compared with each property's value comparer. It is never put into the entry's state, because an insert attached as `Added`, or old values set as `OriginalValues`, would make the handler's save write the row again (or fail the row version check). A deleted row has no entry; its values are on `Entity`.
- **A handler doesn't hear its own saves.** With tracking, the change's connection is marked with `SESSION_CONTEXT`, and the trigger skips rows written by a session marked for the same table, so a handler that saves the table it listens to doesn't loop. Writes to other listened tables are still heard. `IgnoreOwnChanges = false` turns this off; an execution strategy that reopens the connection loses the mark.
- **`Tracking = false`** gives detached entities and no `Context` or `Entry`, like `AsNoTracking()`.
- **One table per entity.** Owned and complex types, inheritance, table splitting and constructor binding are refused when the host starts, with the reason, rather than guessed at. The entity needs a parameterless constructor (it can be private).
- Each listened entity runs as a `SqlTableDependencyWorker`, so it restarts with backoff; its readiness is `EntityChangeListenerHealth<TEntity>` (in `.Hosting`): `AddHealthChecks().AddCheck<EntityChangeListenerHealth<Order>>("order-listener")`. `PersistentId`, `NotifyOn`, `Filter` and `RetryDelay` are on the options; with a `PersistentId` a handler that throws gets the change again, so make handlers that write safe to run twice (`ChangeId` is the same on every redelivery).

## How track record table change is done
SqlTableDependency's record change audit, provides the low-level implementation to receive database record table change notifications by creating SQL Server triggers, queues, and service broker that immediately notifies your application when a record table change happens.

Assuming we want to monitor the Customer table content, we create a SqlTableDependency object specifying the Customer table and the following database objects will be generated:
* Message types
* Contract
* Queue
* Service Broker
* Trigger on table to be monitored
* Stored procedure to clean up the created objects in case the application exits abruptly (that is, when the application terminate without disposing the SqlTableDependency object and persistent id is not set).

![ ](img/DbObjects-min.png)

### Watchdog timeout
The `StartAsync(int timeout = 120, int watchdogTimeout = 180)` method starts the listener to receive record table change notifications.
The `watchdogTimeout` parameter specifies the amount of time in seconds for the watch dog system.

After calling the `StopAsync()` method, record table change notifications are no longer delivered. Database objects created by SqlTableDependency will be deleted (Trigger, Service Broker, Queue, Contract, Messages type and Stored Procedure) if persistent id is not set.

It is a good practice to use SqlTableDependency with an `await using` statement to run `StopAsync()` automatically within `DisposeAsync()`.

When the application exits abruptly, the `StopAsync()` and/or `DisposeAsync()` method will not run. We need a way to cleaning up the SqlTableDependency infrastructure. The `StartAsync()` method takes an optional parameter `watchdogTimeout` which defaults to 180 seconds. If there are no listeners waiting for notifications in this time, the SqlTableDependency infrastructure will be removed.

Debugging can trigger the watchdog. During development, you often spend several minutes inside the debugger before you move on to the next step. Please make sure to increase `watchdogTimeout` when you debug an application, otherwise you will experience an unexpected destruction of database objects in the middle of your debugging activity.

## Limitations
This project targets .NET 10 or later versions.

When the database connection has been lost, if persistent id is not set, there is no way to re-connect SqlTableDependency instance to its queue and notifications will be missed.

Windows service using SqlTableDependency **must not goes to SLEEP mode or IDLE state**. Sleep mode blocks SqlTableDependency code and this result in running the database watch dog that drops all SqlTableDependency's db objects (please see https://stackoverflow.com/questions/6302185/how-to-prevent-windows-from-entering-idle-state).

### Service broker
To use notifications, you must be sure to enable Service Broker for the database. To do this run the SQL command:
```SQL
ALTER DATABASE MyDatabase SET ENABLE_BROKER
```
### Permissions

A database **Administrator**, **db owner**, or member of the **db_owner** role needs no further grants. Otherwise the permission guard checks the **effective** rights via `HAS_PERMS_BY_NAME`, so a right counts whether it comes from a direct grant, a role, or schema ownership.

The Service Broker objects (two queues and the activation procedure) need object-level `REFERENCES`/`ALTER`/`RECEIVE` (e.g. `CREATE SERVICE ... ON QUEUE` needs `REFERENCES` on the queue). The owner of a schema holds those rights on every object in it without any `CONTROL` grant, so the library puts the broker objects in a dedicated `SqlTableDependency` schema (only the trigger stays on the monitored table's schema). No application code change is needed.

For least privilege, pre-create that schema owned by the application principal and grant the narrow set below:

```SQL
CREATE SCHEMA [SqlTableDependency] AUTHORIZATION [app_user];
GRANT CONNECT, CREATE QUEUE, CREATE SERVICE, CREATE CONTRACT, CREATE MESSAGE TYPE, CREATE PROCEDURE TO [app_user];
GRANT ALTER, SELECT ON OBJECT::[dbo].[Customer] TO [app_user];   -- per monitored table
```

| Securable | Permission |
|---|---|
| Database | `CONNECT`, `CREATE QUEUE`, `CREATE SERVICE`, `CREATE CONTRACT`, `CREATE MESSAGE TYPE`, `CREATE PROCEDURE` |
| `[SqlTableDependency]` schema | ownership via `CREATE SCHEMA ... AUTHORIZATION [app_user]` |
| Monitored table | `ALTER` and `SELECT` on `OBJECT::[schema].[table]` (`ALTER` lets the library create the trigger and carries metadata visibility) |

If the schema does not exist the library creates it on startup, which requires `CREATE SCHEMA` (held by `db_owner`/`CONTROL`, and also by a database-scope `GRANT ALTER`); pre-creating it avoids granting any of those. Note this is about *creating* a schema — database-scope `GRANT ALTER`/`GRANT SELECT` are still not equivalent to the object-level grants above: db-scope `ALTER` does not confer `ALTER` on an existing schema or table (only ownership / `CONTROL` / object-level `ALTER` does), which is what the effective-permission guard checks.

Earlier versions also asked for `EXECUTE`, `VIEW DEFINITION`, `VIEW DATABASE STATE` and `SUBSCRIBE QUERY NOTIFICATIONS`. They are no longer required: `SUBSCRIBE QUERY NOTIFICATIONS` belongs to the unrelated `SqlDependency` query-notification feature, and `EXECUTE`/`VIEW DEFINITION` on the activation procedure are implied by ownership of the `SqlTableDependency` schema (the procedure is run by Service Broker itself under its `EXECUTE AS` context, not invoked by the application).

In case you specify SqlTableDependency's QueueExecuteAs property (default value is "SELF"), it can also be necessary set TRUSTWORTHY database property using:
```SQL
ALTER DATABASE MyDatabase SET TRUSTWORTHY ON
```

### String comparison
SqlTableDependency does not consider an empty string different from a string containing only spaces; example: '' and '   ' are considered equals. This means that in there is case of an update from '' to '  ' and vice versa, it will not be notified. Same is true for NULL and empty string.

### In-memory OTLP tables
SqlTableDependency works with traditional disk-based tables, it does not works with In-Memory OLTP tables.

### Compatibility level and database version
Please, check how David Green solved this problem: https://github.com/christiandelbianco/monitor-table-change-with-sqltabledependency/wiki/Contributors

Even if your SQL Server instance is SQL Server 2008 R2 or a later versions, you may face a bug if your Database has been created using an old SQL Server version, for example SQL Server 2005.

To reproduce this issue, you can download Northwind.mdf file and then attach it to your SQL Server 2008 R2 (or greater) instance. Running SqlTableDependency against it, no exception is raised as well as no notification on record table change is detected.

In order to discover your database compatibility version, you can use the following [SQL script](http://jongurgul.com/blog/database-created-version-internal-database-version-dbi_createversion/). 

```SQL
USE <your db>

DECLARE @DBINFO TABLE ([ParentObject] VARCHAR(60),[Object] VARCHAR(60),[Field] VARCHAR(30),[VALUE] VARCHAR(4000))
INSERT INTO @DBINFO
EXECUTE sp_executesql N'DBCC DBINFO WITH TABLERESULTS'
SELECT [Field]
,[VALUE]
,CASE
WHEN [VALUE] = 515 THEN 'SQL 7'
WHEN [VALUE] = 539 THEN 'SQL 2000'
WHEN [VALUE] IN (611,612) THEN 'SQL 2005'
WHEN [VALUE] = 655 THEN 'SQL 2008'
WHEN [VALUE] = 661 THEN 'SQL 2008R2'
WHEN [VALUE] = 706 THEN 'SQL 2012'
WHEN [VALUE] = 782 THEN 'SQL 2014'
WHEN [VALUE] = 852 THEN 'SQL 2016'
WHEN [VALUE] > 852 THEN '> SQL 2016'
ELSE '?'
END [SQLVersion]
FROM @DBINFO
WHERE [Field] IN ('dbi_createversion','dbi_version')
```
Executing this script on a DB created by SQL Server 2008 R2 instance (database name TableDependencyDB), the result is:

![SQL 2008R2](img/2018-04-20%20at%2011-51-49.png)

So, even if your SQL Server instance is 2008 R2 or greater, DB compatibility level (VALUE column) is fundamental to receive record table change notifications.

## SqlTableDependency vs SqlDependency (ADO.NET)
Functionalities comparison between Microsoft ADO.NET SqlDependency and SqlTableDependency:

Functionality | SqlTableDependecy | SqlDependency
------------- | ----------------- | -------------
View | ![No](img/NoSmall.png) | ![Yes](img/YesSmall.png)
Join multiple tables | ![No](img/NoSmall.png) | ![Yes](img/YesSmall.png)
Where | ![Yes](img/YesSmall.png) | ![Yes](img/YesSmall.png)
Generic | ![Yes](img/YesSmall.png) | ![No](img/NoSmall.png)
Notification containing updated values | ![Yes](img/YesSmall.png) | ![No](img/NoSmall.png)
Notification containing old values | ![Yes](img/YesSmall.png) | ![No](img/NoSmall.png)
Notification only on insert | ![Yes](img/YesSmall.png) | ![No](img/NoSmall.png)
Notification only on update | ![Yes](img/YesSmall.png) | ![No](img/NoSmall.png)
Notification only on delete | ![Yes](img/YesSmall.png) | ![No](img/NoSmall.png)
Notification only when specific column is changes | ![Yes](img/YesSmall.png) | ![No](img/NoSmall.png)

## Useful link and tips
* https://sqlrus.com/2014/10/compatibility-level-vs-database-version/
* https://stackoverflow.com/questions/41169144/sqltabledependency-onchange-event-not-fired
* https://stackoverflow.com/questions/11383145/sql-server-2008-service-broker-tutorial-cannot-receive-the-message-exception
* Deleting multiple records then inserting using **sql bulk copy**, only deleted change events are raised: to solve this problem, set **SqlBulkCopyOptions.FireTriggers**. Thanks to Ashraf Ghorabi!

## Contributors
Open-source software (OSS) is a type of computer software in which source code is released under a license in which the copyright holder grants users the rights to study, change, and distribute the software to anyone and for any purpose. Open-source software may be developed in a collaborative public manner. Please, feel free to help and contribute with this project adding your comments, issues, or bugs found as well as proposing fix and enhancements. [See contributors in the original repo](https://github.com/christiandelbianco/monitor-table-change-with-sqltabledependency/wiki/Contributors).

### Acknowledgements
* [Christian Del Bianco](https://github.com/christiandelbianco/monitor-table-change-with-sqltabledependency), the original SqlTableDependency.
* Pull requests to the original project that are merged into this fork:
  * [#215](https://github.com/IsNemoEqualTrue/monitor-table-change-with-sqltabledependency/pull/215) by Mickaël Ivascot: the trigger's auto-drop running last, and stopping waiting on the right task.
  * [#223](https://github.com/IsNemoEqualTrue/monitor-table-change-with-sqltabledependency/pull/223) by Cédric Luthi: a clearer `ServiceBrokerNotEnabledException` message. Its `WITH ROLLBACK IMMEDIATE` was later dropped here, so enabling the broker never kills other sessions.
  * [#231](https://github.com/IsNemoEqualTrue/monitor-table-change-with-sqltabledependency/pull/231) by Sushant Kulkarni: listening to a table without a model class, which became the `ExpandoObject` support.
  * [#254](https://github.com/IsNemoEqualTrue/monitor-table-change-with-sqltabledependency/pull/254) by Alexis Nowikowski: no `UnobservedTaskException` when stopping, with the issue #253 test.
  * [#232](https://github.com/IsNemoEqualTrue/monitor-table-change-with-sqltabledependency/pull/232) by holden888 reported that existing queues weren't found when a persisted listener reused its objects. `Pr232Test` covers that case.
* [Tomas Fabian's SqlTableDependency.Extensions](https://github.com/tomasfabian/Joker/tree/master/SqlTableDependency.Extensions) (part of [Joker](https://github.com/tomasfabian/Joker), MIT). Its observable change feed and buffered bulk notifier were the model for `ReadChangesAsync` and `ReadChangeBatchesAsync`, and its [issue #10](https://github.com/tomasfabian/Joker/issues/10) led to `NotifyOnUnmappedChanges`.