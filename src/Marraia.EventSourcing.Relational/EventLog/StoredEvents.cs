using System.Text.Json;
using Marraia.EventSourcing.Events;
using Marraia.EventSourcing.Serialization;

namespace Marraia.EventSourcing.Relational.EventLog;

/// <summary>Converte o registro do log no <see cref="StoredEvent"/> público.</summary>
internal static class StoredEvents
{
    public static StoredEvent From(EventRecord e, EventTypeRegistry registry)
    {
        var info = registry.Find(e.EventType);
        return new StoredEvent(
            Position: e.Position,
            EventId: e.EventId,
            StreamType: e.StreamType,
            StreamId: e.StreamId,
            Version: e.Version,
            PartitionKey: e.PartitionKey,
            EventType: e.EventType,
            SchemaVersion: e.SchemaVersion,
            Kind: info?.Kind ?? ChangeKind.Other,
            Data: registry.Deserialize(e.EventType, e.Data),
            RawData: e.Data,
            Metadata: new EventMetadata(e.OccurredAt, e.PerformedBy ?? "", e.CorrelationId ?? "", e.CausationId, e.Source),
            RowImage: e.RowImage is null ? null : JsonSerializer.Deserialize<Dictionary<string, string?>>(e.RowImage, EventJson.Options));
    }
}
