using System.Data.Common;
using Marraia.EventSourcing.Journal;
using Marraia.EventSourcing.Relational.Journal;
using Marraia.EventSourcing.Relational.Schema;
using Microsoft.Extensions.DependencyInjection;

namespace Marraia.EventSourcing.Relational.Hosting;

/// <summary>Um tipo de entidade no modo Histórico de eventos, visto pelos serviços de startup e reconciliação.</summary>
internal interface IJournalRegistration
{
    string StreamType { get; }
    string Table { get; }
    Type StateType { get; }
    TimeSpan? ReconcileEvery { get; }
    bool ImportBaselineOnStartup { get; }
    Task ValidateTableAsync(ISqlDialect dialect, TableInfoCache cache, DbConnection connection, CancellationToken ct);
    IExternalChangeCapture Capture(IServiceProvider scopedServices);
}

internal sealed class JournalRegistration<TState, TKey>(JournalDefinition<TState, TKey> definition) : IJournalRegistration where TKey : notnull
{
    public string StreamType => definition.StreamType;
    public string Table => definition.Table;
    public Type StateType => typeof(TState);
    public TimeSpan? ReconcileEvery => definition.ReconcileEvery;
    public bool ImportBaselineOnStartup => definition.ImportBaselineOnStartup;

    public IExternalChangeCapture Capture(IServiceProvider scopedServices) =>
        scopedServices.GetServices<IExternalChangeCapture>().First(c => c.StreamType == StreamType);

    public async Task ValidateTableAsync(ISqlDialect dialect, TableInfoCache cache, DbConnection connection, CancellationToken ct)
    {
        var table = await cache.GetAsync(dialect, connection, null, definition.Table, ct).ConfigureAwait(false);
        var problems = new List<string>();

        foreach (var column in definition.Columns.Append(definition.Key))
            if (!table.Columns.ContainsKey(column.Column))
                problems.Add($"a coluna '{column.Column}' (propriedade {column.Property}) não existe");

        if (table.Columns.ContainsKey(definition.Key.Column) && !table.UniqueSingleColumns.Contains(definition.Key.Column, StringComparer.OrdinalIgnoreCase))
            problems.Add($"a chave '{definition.Key.Column}' precisa ser PRIMARY KEY ou ter índice único só dela");

        if (problems.Count > 0)
            throw new EventSourcingUsageException(
                $"Mapeamento de '{definition.StreamType}' não confere com a tabela '{definition.Table}': {string.Join("; ", problems)}.");
    }
}
