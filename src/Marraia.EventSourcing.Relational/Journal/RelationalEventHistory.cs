using System.Data.Common;
using Marraia.EventSourcing.Events;
using Marraia.EventSourcing.History;
using Marraia.EventSourcing.Relational.Connections;
using Marraia.EventSourcing.Relational.EventLog;

namespace Marraia.EventSourcing.Relational.Journal;

/// <summary>
/// Como o estado de cada versão é obtido: no Histórico de eventos, da cópia da linha; no Event Sourcing, reaplicando
/// os eventos no agregado.
/// </summary>
internal sealed class HistoryShape<TState>(string streamType, StateComparer<TState> comparer, Func<Func<StoredEvent, TState?>> newStateReader)
{
    public string StreamType { get; } = streamType;
    public StateComparer<TState> Comparer { get; } = comparer;
    /// <summary>Um leitor novo por entidade (o do Event Sourcing guarda o agregado sendo reconstruído).</summary>
    public Func<StoredEvent, TState?> NewStateReader() => newStateReader();

    public static HistoryShape<TState> ForJournal<TKey>(JournalDefinition<TState, TKey> definition) where TKey : notnull
    {
        var materializer = new StateMaterializer<TState, TKey>(definition);
        return new HistoryShape<TState>(definition.StreamType,
            new StateComparer<TState>(new[] { definition.Key.Property, definition.Partition?.Property }.OfType<string>()),
            () => e => e.RowImage is { Count: > 0 } row ? materializer.Create(row) : default);
    }
}

/// <summary>
/// Leitura do histórico a partir do log de eventos (mesmo banco ou outro), com o estado de cada versão vindo da cópia
/// da linha. Com o log em outro banco, os eventos ainda na outbox entram na resposta: quem acabou de gravar já vê.
/// </summary>
internal sealed class RelationalEventHistory<TState, TKey> : IEventHistory<TState, TKey> where TKey : notnull
{
    private readonly HistoryShape<TState> _shape;
    private readonly IEventLog _log;
    private readonly EventLogPlacement _placement;
    private readonly IEventStoreConnections _connections;
    private readonly EventTypeRegistry _registry;

    public RelationalEventHistory(HistoryShape<TState> shape, IEventLog log, EventLogPlacement placement,
        IEventStoreConnections connections, EventTypeRegistry registry)
    {
        _shape = shape;
        _log = log;
        _placement = placement;
        _connections = connections;
        _registry = registry;
    }

    public string StreamType => _shape.StreamType;

    public async Task<EntityHistory<TState>?> GetAsync(TKey id, CancellationToken cancellationToken = default)
    {
        var streamId = Text.InvariantText.Format(id)!;
        var pending = await PendingAsync([streamId], cancellationToken).ConfigureAwait(false);   // antes do log: nada escapa entre as duas leituras
        var stored = await _log.ReadStreamAsync(StreamType, streamId, cancellationToken).ConfigureAwait(false);
        var events = Merge(stored, pending);
        return events.Count == 0 ? null : Build(events);
    }

    public async Task<IReadOnlyList<EntityHistory<TState>>> GetByPartitionAsync(string partitionKey, CancellationToken cancellationToken = default)
    {
        var pending = (await PendingAsync(null, cancellationToken).ConfigureAwait(false)).Where(e => e.PartitionKey == partitionKey);
        var stored = await _log.ReadPartitionAsync(StreamType, partitionKey, cancellationToken).ConfigureAwait(false);
        return Group(Merge(stored, pending));
    }

    public async Task<IReadOnlyList<EntityHistory<TState>>> GetDeletedAsync(string partitionKey, CancellationToken cancellationToken = default)
    {
        // Quem está excluído vem do controle (sempre no banco do estado); os eventos vêm do log.
        List<string> ids;
        await using (DbConnection c = _connections.CreateConnection())
        {
            await Db.OpenAsync(c, cancellationToken).ConfigureAwait(false);
            ids = await Db.ListAsync(c, null,
                "SELECT stream_id FROM es_streams WHERE stream_type = @t AND partition_key = @p AND status = 'deleted'",
                r => Db.Text(r, 0)!, cancellationToken, ("@t", StreamType), ("@p", partitionKey)).ConfigureAwait(false);
        }
        if (ids.Count == 0) return [];

        var pending = await PendingAsync(ids, cancellationToken).ConfigureAwait(false);
        var stored = await _log.ReadStreamsAsync(StreamType, ids, cancellationToken).ConfigureAwait(false);
        return Group(Merge(stored, pending));
    }

    private async Task<List<EventRecord>> PendingAsync(IReadOnlyCollection<string>? ids, CancellationToken ct)
    {
        if (!_placement.IsSeparate) return [];
        await using DbConnection c = _connections.CreateConnection();
        await Db.OpenAsync(c, ct).ConfigureAwait(false);
        if (ids is null) return await Outbox.PendingAsync(c, StreamType, null, ct).ConfigureAwait(false);

        var all = new List<EventRecord>();
        foreach (var chunk in ids.Chunk(500))
            all.AddRange(await Outbox.PendingAsync(c, StreamType, chunk, ct).ConfigureAwait(false));
        return all;
    }

    /// <summary>Log + pendentes, sem repetir (um evento pode ter sido entregue entre as duas leituras).</summary>
    private static List<EventRecord> Merge(IEnumerable<EventRecord> stored, IEnumerable<EventRecord> pending) =>
        stored.Concat(pending)
            .GroupBy(e => (e.StreamId, e.Version))
            .Select(g => g.OrderByDescending(e => e.Position).First())
            .OrderBy(e => e.StreamId, StringComparer.Ordinal).ThenBy(e => e.Version)
            .ToList();

    private List<EntityHistory<TState>> Group(List<EventRecord> events) =>
        events.GroupBy(e => e.StreamId).Select(g => Build(g.ToList())).ToList();

    private EntityHistory<TState> Build(IReadOnlyList<EventRecord> events) =>
        EntityHistoryBuilder.Build(events.Select(e => ToStored(e, _registry)).ToList(), _shape.NewStateReader(), _shape.Comparer);

    private static StoredEvent ToStored(EventRecord e, EventTypeRegistry registry) => StoredEvents.From(e, registry);
}
