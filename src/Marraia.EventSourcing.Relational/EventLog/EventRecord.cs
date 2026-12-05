namespace Marraia.EventSourcing.Relational.EventLog;

/// <summary>
/// Um evento como fica no log (<c>es_events</c>), independente de onde o log está. É também o conteúdo da
/// <c>es_outbox</c> quando o log fica em outro banco.
/// </summary>
/// <param name="EventId">Identificador único (idempotência na entrega).</param>
/// <param name="StreamType">Tipo da entidade.</param>
/// <param name="StreamId">Identificador da entidade, como texto.</param>
/// <param name="Version">Versão da entidade depois do evento.</param>
/// <param name="PartitionKey">Agrupamento para auditoria.</param>
/// <param name="EventType">Nome estável do evento.</param>
/// <param name="SchemaVersion">Versão do formato do payload.</param>
/// <param name="Data">Payload JSON, exatamente como gravado.</param>
/// <param name="RowImage">Cópia da linha (modo Histórico de eventos), JSON.</param>
/// <param name="OccurredAt">Instante UTC, em microssegundos.</param>
/// <param name="PerformedBy">Autor.</param>
/// <param name="CorrelationId">Correlação.</param>
/// <param name="CausationId">Causa.</param>
/// <param name="Source">Origem (api, import, legacy…).</param>
/// <param name="Position">Posição global no log; 0 enquanto o evento ainda está na outbox (não entregue).</param>
public sealed record EventRecord(
    Guid EventId,
    string StreamType,
    string StreamId,
    long Version,
    string? PartitionKey,
    string EventType,
    int SchemaVersion,
    string Data,
    string? RowImage,
    DateTimeOffset OccurredAt,
    string? PerformedBy,
    string? CorrelationId,
    string? CausationId,
    string Source,
    long Position = 0);

/// <summary>
/// Onde os eventos ficam guardados e como são lidos. No mesmo banco da tabela (padrão) ou em outro banco
/// (<c>UseSeparate…EventLog</c>), alimentado pela outbox.
/// </summary>
public interface IEventLog
{
    /// <summary>Eventos de uma entidade, em ordem de versão.</summary>
    Task<IReadOnlyList<EventRecord>> ReadStreamAsync(string streamType, string streamId, CancellationToken cancellationToken);

    /// <summary>Eventos de um agrupamento (ex.: cliente), por entidade e versão.</summary>
    Task<IReadOnlyList<EventRecord>> ReadPartitionAsync(string streamType, string partitionKey, CancellationToken cancellationToken);

    /// <summary>Eventos de várias entidades, por entidade e versão.</summary>
    Task<IReadOnlyList<EventRecord>> ReadStreamsAsync(string streamType, IReadOnlyCollection<string> streamIds, CancellationToken cancellationToken);

    /// <summary>Abre um gravador para a entrega da outbox (uma conexão para o lote).</summary>
    Task<IEventLogWriter> OpenWriterAsync(CancellationToken cancellationToken);
}

/// <summary>Grava eventos entregues pela outbox. Idempotente: entregar o mesmo evento duas vezes não duplica.</summary>
public interface IEventLogWriter : IAsyncDisposable
{
    /// <summary>Grava o evento; se ele já estiver lá (mesmo <c>EventId</c>), não faz nada.</summary>
    /// <exception cref="EventSourcingException">Já existe OUTRO evento nessa versão da entidade.</exception>
    Task AppendAsync(EventRecord record, CancellationToken cancellationToken);

    /// <summary>
    /// Grava vários eventos numa única transação: ou todos, ou nenhum. Caminho rápido da entrega da outbox; qualquer
    /// erro (inclusive evento já gravado) desfaz tudo e lança, e quem chamou repete evento a evento com <see cref="AppendAsync"/>.
    /// </summary>
    Task AppendBatchAsync(IReadOnlyList<EventRecord> records, CancellationToken cancellationToken);
}

/// <summary>Situação da entrega para o log em outro banco.</summary>
/// <param name="SeparateDatabase">O log está em outro banco (há outbox).</param>
/// <param name="Pending">Eventos ainda não entregues.</param>
/// <param name="OldestPendingAt">Quando o evento pendente mais antigo foi gravado (mede o atraso).</param>
/// <param name="LastError">Erro da última tentativa de entrega do evento mais antigo, se houver.</param>
public sealed record EventLogStatus(bool SeparateDatabase, long Pending, DateTimeOffset? OldestPendingAt, string? LastError);

/// <summary>Consulta a situação do log (para tela, health check ou monitoramento).</summary>
public interface IEventLogStatus
{
    /// <summary>Situação atual.</summary>
    Task<EventLogStatus> GetAsync(CancellationToken cancellationToken = default);
}

/// <summary>Opções da entrega para o log em outro banco.</summary>
public sealed class EventLogOptions
{
    /// <summary>De quanto em quanto tempo a outbox é verificada. Padrão: 1 segundo.</summary>
    public TimeSpan PollInterval { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Eventos lidos da outbox por vez. Padrão: 200.</summary>
    public int BatchSize { get; set; } = 200;

    /// <summary>
    /// Por quanto tempo um evento já entregue fica na outbox. Padrão: <see cref="TimeSpan.Zero"/>, apagado na hora da
    /// entrega (um DELETE por lote, pela chave), o que mantém a outbox do tamanho da fila no banco da tabela. O histórico
    /// completo já está em <c>es_events</c>. Maior que zero: marca <c>delivered_at</c> e apaga depois, só para
    /// diagnóstico; custa cerca de 2x mais escrita e binlog no banco da tabela.
    /// </summary>
    public TimeSpan RetainDelivered { get; set; } = TimeSpan.Zero;

    /// <summary>Espera máxima entre tentativas quando o outro banco está fora. Padrão: 30 segundos.</summary>
    public TimeSpan MaxRetryDelay { get; set; } = TimeSpan.FromSeconds(30);
}
