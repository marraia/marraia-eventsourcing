using Marraia.EventSourcing.Events;

namespace Marraia.EventSourcing.Journal;

/// <summary>
/// Modo <b>Histórico de eventos</b>: a sua tabela continua sendo a fonte da verdade do estado, e cada mudança é
/// registrada como evento de domínio, com autor, motivo e a linha depois da mudança.
/// </summary>
/// <remarks>
/// <para>Todas as gravações exigem uma transação aberta (a mesma em que o seu sistema grava a tabela).</para>
/// <para>Ordem recomendada dentro da transação: <see cref="SyncAsync"/> → sua gravação → <see cref="RecordAsync"/>.
/// Na exclusão física, <see cref="RecordAsync"/> vem <b>antes</b> do DELETE.</para>
/// </remarks>
/// <typeparam name="TState">Estado (record) que espelha as colunas mapeadas da tabela.</typeparam>
/// <typeparam name="TKey">Tipo da chave da tabela (Guid, int, long ou string).</typeparam>
public interface IEventJournal<TState, TKey> where TKey : notnull
{
    /// <summary>
    /// Registra o evento lendo a linha atual da tabela (na mesma transação, já com a sua alteração).
    /// </summary>
    /// <param name="id">Chave da linha.</param>
    /// <param name="domainEvent">Evento de domínio com <see cref="EventTypeAttribute"/>; o <c>Kind</c> define as regras.</param>
    /// <param name="expectedVersion">Se informado, falha com <see cref="ConcurrencyException"/> quando a versão atual for outra.</param>
    /// <param name="cancellationToken">Cancelamento.</param>
    /// <returns>A nova versão da entidade.</returns>
    Task<long> RecordAsync(TKey id, IDomainEvent domainEvent, long? expectedVersion = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// Registra antes, se houver, uma mudança feita direto no banco (fora da aplicação). Chame no início da transação,
    /// antes de alterar a linha, para que a mudança externa não se misture com a sua.
    /// </summary>
    /// <returns>A versão atual, ou <c>null</c> se a entidade não existe nem na tabela nem no histórico.</returns>
    Task<long?> SyncAsync(TKey id, CancellationToken cancellationToken = default);

    /// <summary>
    /// Recria a linha excluída a partir da última cópia guardada (inclusive colunas não mapeadas) e registra o evento
    /// de restauração (<c>Kind = Restored</c>).
    /// </summary>
    /// <returns>A nova versão.</returns>
    Task<long> RestoreRowAsync(TKey id, IDomainEvent restoredEvent, long? expectedVersion = null, CancellationToken cancellationToken = default);

    /// <summary>Última cópia conhecida da linha (coluna → valor em texto invariante), inclusive de linhas excluídas.</summary>
    Task<IReadOnlyDictionary<string, string?>?> GetLastRowAsync(TKey id, CancellationToken cancellationToken = default);

    /// <summary>Versão atual de cada entidade informada (as que não têm histórico ficam de fora).</summary>
    Task<IReadOnlyDictionary<TKey, long>> GetVersionsAsync(IReadOnlyCollection<TKey> ids, CancellationToken cancellationToken = default);
}

/// <summary>Resultado de uma reconciliação ou carga inicial.</summary>
/// <param name="Inspected">Registros verificados.</param>
/// <param name="Recorded">Eventos gravados.</param>
/// <param name="Failed">Registros que falharam (serão tentados de novo no próximo ciclo).</param>
public sealed record CaptureResult(int Inspected, int Recorded, int Failed);

/// <summary>Detecção de mudanças feitas direto no banco e carga inicial, para um tipo de entidade.</summary>
public interface IExternalChangeCapture
{
    /// <summary>Tipo da entidade (ex.: <c>payment</c>).</summary>
    string StreamType { get; }

    /// <summary>Compara a tabela com o histórico e registra o que mudou por fora.</summary>
    Task<CaptureResult> ReconcileAsync(CancellationToken cancellationToken = default);

    /// <summary>Cria o histórico (evento <c>Imported</c>) das linhas que ainda não têm. Idempotente.</summary>
    Task<CaptureResult> ImportBaselineAsync(CancellationToken cancellationToken = default);
}
