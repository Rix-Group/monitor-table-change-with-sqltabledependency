using TableDependency.SqlClient.Hosting;

namespace TableDependency.SqlClient.EntityFrameworkCore.Hosting;

/// <summary>The readiness of <typeparamref name="TEntity"/>'s listener; add it with <c>AddHealthChecks().AddCheck&lt;EntityChangeListenerHealth&lt;TEntity&gt;&gt;(name)</c>.</summary>
public sealed class EntityChangeListenerHealth<TEntity> : TableDependencyWorkerHealth where TEntity : class;