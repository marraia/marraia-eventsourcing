namespace Marraia.EventSourcing.History;

/// <summary>Leitura do histórico de um tipo de entidade (funciona nos dois modos).</summary>
public interface IEventHistory<TState, TKey> where TKey : notnull
{
    /// <summary>Tipo da entidade.</summary>
    string StreamType { get; }

    /// <summary>Histórico de uma entidade; <c>null</c> se ela não tem eventos.</summary>
    Task<EntityHistory<TState>?> GetAsync(TKey id, CancellationToken cancellationToken = default);

    /// <summary>Histórico de todas as entidades de um agrupamento (ex.: todos os pagamentos de um cliente).</summary>
    Task<IReadOnlyList<EntityHistory<TState>>> GetByPartitionAsync(string partitionKey, CancellationToken cancellationToken = default);

    /// <summary>Entidades do agrupamento cuja última versão é uma exclusão.</summary>
    Task<IReadOnlyList<EntityHistory<TState>>> GetDeletedAsync(string partitionKey, CancellationToken cancellationToken = default);
}
