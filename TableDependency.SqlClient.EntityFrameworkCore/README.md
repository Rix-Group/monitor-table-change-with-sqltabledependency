# Rix.SqlTableDependency.EntityFrameworkCore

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


The change notifications themselves come from [Rix.SqlTableDependency](https://www.nuget.org/packages/Rix.SqlTableDependency/); its README covers permissions, Service Broker and persisted listeners.