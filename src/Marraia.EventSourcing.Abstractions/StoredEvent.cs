using Marraia.EventSourcing.Events;

namespace Marraia.EventSourcing;

/// <summary>Um evento como está gravado: envelope + payload.</summary>
/// <param name="Position">Posição global no log (crescente, pode ter buracos).</param>
/// <param name="EventId">Identificador único do evento.</param>
/// <param name="StreamType">Tipo da entidade (ex.: <c>payment</c>).</param>
/// <param name="StreamId">Identificador da entidade, como texto.</param>
/// <param name="Version">Versão da entidade depois deste evento (1, 2, 3…).</param>
/// <param name="PartitionKey">Agrupamento para auditoria (ex.: o cliente).</param>
/// <param name="EventType">Nome estável do evento (<see cref="EventTypeAttribute"/>).</param>
/// <param name="SchemaVersion">Versão do formato do payload.</param>
/// <param name="Kind">Como o evento aparece no histórico.</param>
/// <param name="Data">Evento desserializado; <c>null</c> se o tipo não está registrado nesta aplicação.</param>
/// <param name="RawData">Payload JSON exatamente como gravado.</param>
/// <param name="Metadata">Quem, quando, de onde.</param>
/// <param name="RowImage">No modo Histórico de eventos: a linha da tabela depois do evento (antes, na exclusão).</param>
public sealed record StoredEvent(
    long Position,
    Guid EventId,
    string StreamType,
    string StreamId,
    long Version,
    string? PartitionKey,
    string EventType,
    int SchemaVersion,
    ChangeKind Kind,
    IDomainEvent? Data,
    string RawData,
    EventMetadata Metadata,
    IReadOnlyDictionary<string, string?>? RowImage);
