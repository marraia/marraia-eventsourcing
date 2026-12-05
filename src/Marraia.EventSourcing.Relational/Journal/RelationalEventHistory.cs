using System.Data.Common;
using Marraia.EventSourcing.Events;
using Marraia.EventSourcing.History;
using Marraia.EventSourcing.Relational.Connections;

namespace Marraia.EventSourcing.Relational.Journal;

/// <summary>Leitura do histórico a partir de <c>es_events</c>, com o estado de cada versão vindo da cópia da linha.</summary>
internal sealed class RelationalEventHistory<TState, TKey> : IEventHistory<TState, TKey> where TKey : notnull
{
    private const string Columns = """
        SELECT position, event_id, stream_type, stream_id, version, partition_key, event_type, schema_version,
               data, row_image, occurred_at, performed_by, correlation_id, causation_id, source
        FROM es_events
        """;

    private readonly JournalDefinition<TState, TKey> _def;
    private readonly IEventStoreConnections _connections;
    private readonly EventTypeRegistry _registry;
    private readonly StateMaterializer<TState, TKey> _materializer;
    private readonly StateComparer<TState> _comparer;

    public RelationalEventHistory(JournalDefinition<TState, TKey> definition, IEventStoreConnections connections, EventTypeRegistry registry)
    {
        _def = definition;
        _connections = connections;
        _registry = registry;
        _materializer = new StateMaterializer<TState, TKey>(definition);
        _comparer = new StateComparer<TState>(new[] { definition.Key.Property, definition.Partition?.Property }.OfType<string>());
    }

    public string StreamType => _def.StreamType;

    public async Task<EntityHistory<TState>?> GetAsync(TKey id, CancellationToken cancellationToken = default)
    {
        var events = await ReadAsync($"{Columns} WHERE stream_type = @t AND stream_id = @id ORDER BY version", cancellationToken,
            ("@id", JournalDefinition<TState, TKey>.KeyToText(id))).ConfigureAwait(false);
        return events.Count == 0 ? null : Build(events);
    }

    public async Task<IReadOnlyList<EntityHistory<TState>>> GetByPartitionAsync(string partitionKey, CancellationToken cancellationToken = default)
    {
        var events = await ReadAsync($"{Columns} WHERE stream_type = @t AND partition_key = @p ORDER BY stream_id, version", cancellationToken,
            ("@p", partitionKey)).ConfigureAwait(false);
        return events.GroupBy(e => e.StreamId).Select(g => Build(g.ToList())).ToList();
    }

    public async Task<IReadOnlyList<EntityHistory<TState>>> GetDeletedAsync(string partitionKey, CancellationToken cancellationToken = default)
    {
        var events = await ReadAsync($"""
            {Columns} WHERE stream_type = @t AND stream_id IN (
                SELECT stream_id FROM es_streams WHERE stream_type = @t AND partition_key = @p AND status = 'deleted')
            ORDER BY stream_id, version
            """, cancellationToken, ("@p", partitionKey)).ConfigureAwait(false);
        return events.GroupBy(e => e.StreamId).Select(g => Build(g.ToList())).ToList();
    }

    private EntityHistory<TState> Build(IReadOnlyList<StoredEvent> events) =>
        EntityHistoryBuilder.Build(events, e => e.RowImage is { Count: > 0 } row ? _materializer.Create(row) : default, _comparer);

    private async Task<List<StoredEvent>> ReadAsync(string sql, CancellationToken ct, params (string, object?)[] parameters)
    {
        await using DbConnection c = _connections.CreateConnection();
        await Db.OpenAsync(c, ct).ConfigureAwait(false);
        return await Db.ListAsync(c, null, sql, Map, ct, [("@t", _def.StreamType), .. parameters]).ConfigureAwait(false);
    }

    private StoredEvent Map(DbDataReader r)
    {
        var eventType = Db.Text(r, 6)!;
        var data = Db.Text(r, 8)!;
        var info = _registry.Find(eventType);
        return new StoredEvent(
            Position: Db.Long(r, 0),
            EventId: Db.Guid(r, 1),
            StreamType: Db.Text(r, 2)!,
            StreamId: Db.Text(r, 3)!,
            Version: Db.Long(r, 4),
            PartitionKey: Db.Text(r, 5),
            EventType: eventType,
            SchemaVersion: Convert.ToInt32(r.GetValue(7), System.Globalization.CultureInfo.InvariantCulture),
            Kind: info?.Kind ?? ChangeKind.Other,
            Data: _registry.Deserialize(eventType, data),
            RawData: data,
            Metadata: new EventMetadata(Db.Utc(r, 10), Db.Text(r, 11) ?? "", Db.Text(r, 12) ?? "", Db.Text(r, 13), Db.Text(r, 14)!),
            RowImage: JournalEngine<TState, TKey>.Deserialize(Db.Text(r, 9)));
    }
}
