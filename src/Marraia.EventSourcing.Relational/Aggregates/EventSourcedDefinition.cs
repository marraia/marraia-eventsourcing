using System.Data.Common;
using Marraia.EventSourcing.Aggregates;

namespace Marraia.EventSourcing.Relational.Aggregates;

/// <summary>Configuração de um tipo de agregado no modo Event Sourcing.</summary>
public sealed class EventSourcedDefinition<TAggregate, TKey> where TAggregate : AggregateRoot<TKey> where TKey : notnull
{
    internal EventSourcedDefinition(string streamType) => StreamType = streamType;

    /// <summary>Tipo da entidade (ex.: <c>invoice</c>). Fica gravado em todos os eventos.</summary>
    public string StreamType { get; }

    /// <summary>Agrupamento usado na auditoria (ex.: o cliente), calculado a partir do agregado.</summary>
    public Func<TAggregate, object?>? Partition { get; internal set; }

    /// <summary>Projeções atualizadas na mesma transação dos eventos, na ordem configurada.</summary>
    public IReadOnlyList<Type> Projections => _projections;

    internal readonly List<Type> _projections = [];
}

/// <summary>Configuração fluente do modo Event Sourcing.</summary>
public sealed class EventSourcedBuilder<TAggregate, TKey> where TAggregate : AggregateRoot<TKey> where TKey : notnull
{
    internal EventSourcedBuilder(EventSourcedDefinition<TAggregate, TKey> definition) => Definition = definition;

    internal EventSourcedDefinition<TAggregate, TKey> Definition { get; }

    /// <summary>Agrupamento usado na auditoria (ex.: <c>i =&gt; i.CustomerId</c>). Calculado depois de cada comando.</summary>
    public EventSourcedBuilder<TAggregate, TKey> PartitionBy(Func<TAggregate, object?> partition)
    {
        ArgumentNullException.ThrowIfNull(partition);
        Definition.Partition = partition;
        return this;
    }

    /// <summary>
    /// Projeção inline: atualizada na mesma transação dos eventos (ex.: uma tabela de leitura). Resolvida pela injeção
    /// de dependência (escopo da operação). Precisa ser idempotente: a reconstrução chama de novo com todos os eventos.
    /// </summary>
    public EventSourcedBuilder<TAggregate, TKey> Project<TProjection>() where TProjection : class, IRelationalInlineProjection<TAggregate>
    {
        if (!Definition._projections.Contains(typeof(TProjection)))
            Definition._projections.Add(typeof(TProjection));
        return this;
    }
}

/// <summary>Onde a projeção grava: a mesma conexão e transação dos eventos.</summary>
/// <param name="Connection">Conexão aberta (banco do estado).</param>
/// <param name="Transaction">Transação dos eventos.</param>
/// <param name="StreamType">Tipo da entidade.</param>
/// <param name="StreamId">Identificador, como texto.</param>
/// <param name="IsRebuild">Chamada pela reconstrução (todos os eventos), não por um comando.</param>
public sealed record RelationalProjectionContext(DbConnection Connection, DbTransaction Transaction, string StreamType, string StreamId,
    bool IsRebuild = false);

/// <summary>
/// Projeção inline do modo Event Sourcing. Recebe o agregado <b>depois</b> dos eventos e os eventos novos.
/// O jeito mais seguro é gravar a partir do estado do agregado (upsert; e DELETE quando <c>IsDeleted</c>): assim a
/// projeção é idempotente e a reconstrução funciona sem código extra.
/// </summary>
/// <typeparam name="TAggregate">O agregado.</typeparam>
public interface IRelationalInlineProjection<in TAggregate>
{
    /// <summary>Atualiza a projeção. Uma exceção desfaz a transação inteira (eventos inclusive).</summary>
    Task ApplyAsync(RelationalProjectionContext context, TAggregate aggregate, IReadOnlyList<StoredEvent> events, CancellationToken cancellationToken);
}

/// <summary>Reconstrói as projeções inline de um tipo de agregado a partir dos eventos.</summary>
public interface IProjectionRebuilder<TAggregate>
{
    /// <summary>
    /// Passa por todas as entidades do tipo (uma transação por entidade) e chama cada projeção com o agregado
    /// reconstruído e todos os eventos. Use depois de criar uma projeção nova ou corrigir uma existente.
    /// </summary>
    /// <returns>Quantas entidades foram projetadas.</returns>
    Task<int> RebuildAsync(CancellationToken cancellationToken = default);
}
