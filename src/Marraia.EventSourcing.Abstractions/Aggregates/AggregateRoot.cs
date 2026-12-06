using System.Collections.Concurrent;
using System.ComponentModel;
using System.Reflection;
using Marraia.EventSourcing.Events;

namespace Marraia.EventSourcing.Aggregates;

/// <summary>
/// Base de um agregado no modo <b>Event Sourcing</b>: os eventos são a fonte da verdade e o estado é recalculado a
/// partir deles. O comando valida as regras e chama <see cref="Raise"/>; <see cref="When"/> só aplica o fato.
/// </summary>
/// <remarks>
/// <para><see cref="When"/> roda de novo toda vez que o agregado é lido: sem validação, sem relógio, sem efeitos colaterais.</para>
/// <para>O construtor sem parâmetros pode ser privado: a biblioteca o usa para reconstruir o agregado.</para>
/// </remarks>
/// <typeparam name="TKey">Tipo do identificador (Guid, long, string…).</typeparam>
public abstract class AggregateRoot<TKey> : IEventSourcedAggregate where TKey : notnull
{
    private static readonly ConcurrentDictionary<Type, ChangeKind> Kinds = new();
    private readonly List<IDomainEvent> _uncommitted = [];

    /// <summary>Identificador. Atribua no <see cref="When"/> do evento de criação.</summary>
    public TKey Id { get; protected set; } = default!;

    /// <summary>Versão gravada (0 enquanto o agregado é novo). Não conta os eventos ainda não salvos.</summary>
    public long Version { get; private set; }

    /// <summary>A última mudança foi uma exclusão (evento com <c>Kind = Deleted</c>).</summary>
    public bool IsDeleted { get; private set; }

    /// <summary>Registra um fato novo: aplica no estado (<see cref="When"/>) e guarda para gravar.</summary>
    protected void Raise(IDomainEvent domainEvent)
    {
        ArgumentNullException.ThrowIfNull(domainEvent);
        Apply(domainEvent);
        _uncommitted.Add(domainEvent);
    }

    /// <summary>Aplica um evento no estado. Só atribuições: nada de regra, relógio ou exceção.</summary>
    [System.Diagnostics.CodeAnalysis.SuppressMessage("Naming", "CA1716", Justification = "Nome consagrado em Event Sourcing (o comando decide, o When aplica).")]
    protected abstract void When(IDomainEvent domainEvent);

    private void Apply(IDomainEvent domainEvent)
    {
        When(domainEvent);
        IsDeleted = KindOf(domainEvent) switch
        {
            ChangeKind.Deleted => true,
            ChangeKind.Created or ChangeKind.Restored or ChangeKind.Imported => false,
            _ => IsDeleted,
        };
    }

    private static ChangeKind KindOf(IDomainEvent e) =>
        Kinds.GetOrAdd(e.GetType(), t => t.GetCustomAttribute<EventTypeAttribute>()?.Kind ?? ChangeKind.Other);

    IReadOnlyList<IDomainEvent> IEventSourcedAggregate.UncommittedEvents => _uncommitted;

    object IEventSourcedAggregate.Key => Id;

    void IEventSourcedAggregate.LoadFromHistory(IDomainEvent domainEvent, long version)
    {
        Apply(domainEvent);
        Version = version;
    }

    void IEventSourcedAggregate.MarkCommitted(long version)
    {
        _uncommitted.Clear();
        Version = version;
    }
}

/// <summary>Uso interno da biblioteca: reconstruir e gravar um agregado.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public interface IEventSourcedAggregate
{
    /// <summary>Eventos gerados e ainda não gravados.</summary>
    IReadOnlyList<IDomainEvent> UncommittedEvents { get; }

    /// <summary>O identificador, sem tipo.</summary>
    object Key { get; }

    /// <summary>Reaplica um evento gravado.</summary>
    void LoadFromHistory(IDomainEvent domainEvent, long version);

    /// <summary>Marca os eventos como gravados.</summary>
    void MarkCommitted(long version);
}

/// <summary>
/// O agregado expõe o seu estado como um record simples: é ele que aparece no histórico, na comparação entre
/// versões e na auditoria (os mesmos recursos do modo Histórico de eventos).
/// </summary>
public interface IHasState<out TState>
{
    /// <summary>O estado atual.</summary>
    TState ToState();
}

/// <summary>Leitura e gravação de agregados do modo Event Sourcing.</summary>
/// <remarks>
/// Cada gravação usa a transação aberta pela aplicação, se houver (mesma transação de outras gravações); senão,
/// abre a sua. Na mesma transação: confere a versão, grava os eventos e atualiza as projeções inline.
/// </remarks>
public interface IAggregateRepository<TAggregate, TKey> where TAggregate : AggregateRoot<TKey> where TKey : notnull
{
    /// <summary>O agregado na última versão (inclusive excluído: veja <see cref="AggregateRoot{TKey}.IsDeleted"/>); <c>null</c> se não existe.</summary>
    Task<TAggregate?> FindAsync(TKey id, CancellationToken cancellationToken = default);

    /// <summary>O agregado na última versão. Falha com <see cref="StreamNotFoundException"/> se não existe ou está excluído.</summary>
    Task<TAggregate> GetAsync(TKey id, CancellationToken cancellationToken = default);

    /// <summary>O agregado como estava numa versão (viagem no tempo); <c>null</c> se a versão não existe.</summary>
    Task<TAggregate?> FindAtVersionAsync(TKey id, long version, CancellationToken cancellationToken = default);

    /// <summary>Grava um agregado novo. Falha com <see cref="ConcurrencyException"/> se o id já foi usado.</summary>
    /// <returns>A versão depois da gravação.</returns>
    Task<long> CreateAsync(TAggregate aggregate, CancellationToken cancellationToken = default);

    /// <summary>
    /// Carrega, executa o comando e grava os eventos gerados, na mesma transação. Um agregado excluído só aceita
    /// um evento de restauração (<c>Kind = Restored</c>); qualquer outro vira <see cref="StreamNotFoundException"/>.
    /// </summary>
    /// <param name="id">Identificador.</param>
    /// <param name="command">O comando (método do agregado). Sem eventos gerados, nada é gravado.</param>
    /// <param name="expectedVersion">Se informado, falha com <see cref="ConcurrencyException"/> quando a versão atual for outra.</param>
    /// <param name="cancellationToken">Cancelamento.</param>
    /// <returns>A versão depois da gravação.</returns>
    Task<long> UpdateAsync(TKey id, Action<TAggregate> command, long? expectedVersion = null, CancellationToken cancellationToken = default);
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
