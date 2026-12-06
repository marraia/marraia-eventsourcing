using System.Data.Common;
using System.Reflection;
using Marraia.EventSourcing.Aggregates;
using Marraia.EventSourcing.Events;
using Marraia.EventSourcing.History;
using Marraia.EventSourcing.Metadata;
using Marraia.EventSourcing.Relational.Connections;
using Marraia.EventSourcing.Relational.EventLog;
using Marraia.EventSourcing.Relational.Journal;
using Marraia.EventSourcing.Text;
using Microsoft.Extensions.DependencyInjection;

namespace Marraia.EventSourcing.Relational.Aggregates;

/// <summary>
/// Modo Event Sourcing sobre as mesmas tabelas do modo Histórico de eventos: <c>es_streams</c> (versão e trava por
/// entidade), <c>es_events</c> (ou <c>es_outbox</c>, com o log em outro banco). Os eventos são a fonte da verdade.
/// </summary>
internal sealed class RelationalAggregateRepository<TAggregate, TKey>(
    EventSourcedDefinition<TAggregate, TKey> definition,
    EventTypeRegistry registry,
    EventLogPlacement placement,
    IEventLog log,
    IEventStoreConnections connections,
    EventMetadataFactory metadata,
    ISqlDialect sql,
    IServiceProvider services) : IAggregateRepository<TAggregate, TKey>, IProjectionRebuilder<TAggregate>
    where TAggregate : AggregateRoot<TKey> where TKey : notnull
{
    private string Type => definition.StreamType;

    public async Task<TAggregate?> FindAsync(TKey id, CancellationToken cancellationToken = default)
    {
        var events = await ReadAsync(Text(id), cancellationToken).ConfigureAwait(false);
        return events.Count == 0 ? null : Rehydrate(events, long.MaxValue);
    }

    public async Task<TAggregate> GetAsync(TKey id, CancellationToken cancellationToken = default) =>
        await FindAsync(id, cancellationToken).ConfigureAwait(false) is { IsDeleted: false } aggregate
            ? aggregate
            : throw new StreamNotFoundException(Type, Text(id));

    public async Task<TAggregate?> FindAtVersionAsync(TKey id, long version, CancellationToken cancellationToken = default)
    {
        var events = await ReadAsync(Text(id), cancellationToken).ConfigureAwait(false);
        return version < 1 || version > events.Count ? null : Rehydrate(events, version);
    }

    public async Task<long> CreateAsync(TAggregate aggregate, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(aggregate);
        var es = (IEventSourcedAggregate)aggregate;
        if (aggregate.Version != 0)
            throw new EventSourcingUsageException($"{Type}: o agregado já foi gravado (versão {aggregate.Version}); use UpdateAsync.");
        if (es.UncommittedEvents.Count == 0)
            throw new EventSourcingUsageException($"{Type}: o agregado não tem eventos para gravar. Crie-o com um método que chame Raise(...).");
        if (EqualityComparer<TKey>.Default.Equals(aggregate.Id, default!))
            throw new EventSourcingUsageException($"{Type}: o Id do agregado está vazio. Atribua o Id no When do evento de criação.");

        var id = Text(aggregate.Id);
        var version = await InTransactionAsync(async (c, tx) =>
        {
            if (await LockAsync(c, tx, id, cancellationToken).ConfigureAwait(false) is { } existing)
                throw new ConcurrencyException(Type, id, 0, existing.Version);
            return await AppendAsync(c, tx, id, null, aggregate, cancellationToken).ConfigureAwait(false);
        }, cancellationToken).ConfigureAwait(false);

        es.MarkCommitted(version);
        return version;
    }

    public async Task<long> UpdateAsync(TKey id, Action<TAggregate> command, long? expectedVersion = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(command);
        var text = Text(id);
        TAggregate? aggregate = null;

        var version = await InTransactionAsync(async (c, tx) =>
        {
            var stream = await LockAsync(c, tx, text, cancellationToken).ConfigureAwait(false)
                ?? throw new StreamNotFoundException(Type, text);
            var events = await LoadInTransactionAsync(c, tx, text, stream.Version, cancellationToken).ConfigureAwait(false);
            aggregate = Rehydrate(events, long.MaxValue);

            if (expectedVersion is { } expected && expected != stream.Version)
                throw new ConcurrencyException(Type, text, expected, stream.Version);

            var wasDeleted = aggregate.IsDeleted;
            command(aggregate);
            var pending = ((IEventSourcedAggregate)aggregate).UncommittedEvents;
            if (pending.Count == 0) return stream.Version;
            if (wasDeleted && registry.Get(pending[0]).Kind != ChangeKind.Restored)
                throw new StreamNotFoundException(Type, text);

            return await AppendAsync(c, tx, text, stream, aggregate, cancellationToken).ConfigureAwait(false);
        }, cancellationToken).ConfigureAwait(false);

        ((IEventSourcedAggregate)aggregate!).MarkCommitted(version);
        return version;
    }

    public async Task<int> RebuildAsync(CancellationToken cancellationToken = default)
    {
        if (definition.Projections.Count == 0) return 0;
        var count = 0;
        string? last = null;
        while (true)
        {
            List<string> ids;
            await using (var c = connections.CreateConnection())
            {
                await Db.OpenAsync(c, cancellationToken).ConfigureAwait(false);
                ids = await Db.ListAsync(c, null,
                    $"SELECT stream_id FROM es_streams WHERE stream_type = @t {(last is null ? "" : "AND stream_id > @last")} ORDER BY stream_id {sql.Limit(500)}",
                    r => Db.Text(r, 0)!, cancellationToken,
                    last is null ? [("@t", Type)] : [("@t", Type), ("@last", last)]).ConfigureAwait(false);
            }
            if (ids.Count == 0) return count;

            foreach (var id in ids)
            {
                await using var c = connections.CreateConnection();
                await Db.OpenAsync(c, cancellationToken).ConfigureAwait(false);
                await using var tx = await c.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
                if (await LockAsync(c, tx, id, cancellationToken).ConfigureAwait(false) is not { } stream) continue;
                var events = await LoadInTransactionAsync(c, tx, id, stream.Version, cancellationToken).ConfigureAwait(false);
                var aggregate = Rehydrate(events, long.MaxValue);
                await ProjectAsync(new RelationalProjectionContext(c, tx, Type, id, IsRebuild: true), aggregate,
                    events.Select(e => StoredEvents.From(e, registry)).ToList(), cancellationToken).ConfigureAwait(false);
                await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
                count++;
            }
            last = ids[^1];
        }
    }

    // ---------------------------------------------------------------- gravação

    private sealed record StreamLock(long Version, bool IsDeleted);

    private async Task<StreamLock?> LockAsync(DbConnection c, DbTransaction tx, string id, CancellationToken ct)
    {
        var rows = await Db.ListAsync(c, tx,
            "SELECT version, status FROM es_streams WHERE stream_type = @t AND stream_id = @id FOR UPDATE",
            r => new StreamLock(Db.Long(r, 0), Db.Text(r, 1) == "deleted"), ct, ("@t", Type), ("@id", id)).ConfigureAwait(false);
        return rows.Count == 0 ? null : rows[0];
    }

    private async Task<long> AppendAsync(DbConnection c, DbTransaction tx, string id, StreamLock? stream, TAggregate aggregate, CancellationToken ct)
    {
        var pending = ((IEventSourcedAggregate)aggregate).UncommittedEvents;
        var previous = stream?.Version ?? 0;
        var meta = metadata.Create();
        var occurredAt = Db.ToDb(meta.OccurredAt);
        var partition = definition.Partition is null ? null : InvariantText.Format(definition.Partition(aggregate));

        var records = pending.Select((e, i) =>
        {
            var info = registry.Get(e);
            return new EventRecord(Guid.NewGuid(), Type, id, previous + i + 1, partition, info.Name, info.Version,
                EventTypeRegistry.Serialize(e), null, new DateTimeOffset(occurredAt), meta.PerformedBy, meta.CorrelationId,
                meta.CausationId, meta.Source);
        }).ToList();
        var version = records[^1].Version;
        var status = aggregate.IsDeleted ? "deleted" : "active";

        try
        {
            if (placement.IsSeparate)
                foreach (var record in records)
                    await Outbox.EnqueueAsync(c, tx, record, ct).ConfigureAwait(false);
            else
                await RelationalEventLog.InsertManyAsync(c, tx, records, ct).ConfigureAwait(false);

            if (stream is null)
                await Db.ExecuteAsync(c, tx, """
                    INSERT INTO es_streams (stream_type, stream_id, partition_key, version, status, row_hash, hash_version, row_image, created_at, updated_at)
                    VALUES (@t, @id, @p, @v, @s, NULL, NULL, NULL, @at, @at)
                    """, ct, ("@t", Type), ("@id", id), ("@p", partition), ("@v", version), ("@s", status), ("@at", occurredAt)).ConfigureAwait(false);
            else if (await Db.ExecuteAsync(c, tx, """
                         UPDATE es_streams SET version = @v, status = @s, partition_key = @p, updated_at = @at
                         WHERE stream_type = @t AND stream_id = @id AND version = @prev
                         """, ct, ("@v", version), ("@s", status), ("@p", partition), ("@at", occurredAt), ("@t", Type), ("@id", id),
                         ("@prev", previous)).ConfigureAwait(false) != 1)
                throw new ConcurrencyException(Type, id, previous, version);
        }
        catch (DbException ex) when (sql.IsUniqueViolation(ex))
        {
            throw new ConcurrencyException(Type, id, previous, version);
        }

        await ProjectAsync(new RelationalProjectionContext(c, tx, Type, id), aggregate,
            records.Select(r => StoredEvents.From(r, registry)).ToList(), ct).ConfigureAwait(false);
        return version;
    }

    private async Task ProjectAsync(RelationalProjectionContext context, TAggregate aggregate, IReadOnlyList<StoredEvent> events, CancellationToken ct)
    {
        foreach (var type in definition.Projections)
        {
            var projection = (IRelationalInlineProjection<TAggregate>)services.GetRequiredService(type);
            await projection.ApplyAsync(context, aggregate, events, ct).ConfigureAwait(false);
        }
    }

    /// <summary>Transação da aplicação, se houver; senão, uma própria (confirmada no fim).</summary>
    private async Task<long> InTransactionAsync(Func<DbConnection, DbTransaction, Task<long>> work, CancellationToken ct)
    {
        if (connections.GetAmbientTransaction() is { Connection: { } ambient } tx)
            return await work(ambient, tx).ConfigureAwait(false);

        await using var c = connections.CreateConnection();
        await Db.OpenAsync(c, ct).ConfigureAwait(false);
        await using var own = await c.BeginTransactionAsync(ct).ConfigureAwait(false);
        var version = await work(c, own).ConfigureAwait(false);
        await own.CommitAsync(ct).ConfigureAwait(false);
        return version;
    }

    // ---------------------------------------------------------------- leitura

    /// <summary>Leitura sem trava: outbox antes do log, para nada escapar entre as duas leituras.</summary>
    private async Task<List<EventRecord>> ReadAsync(string id, CancellationToken ct)
    {
        await using var c = connections.CreateConnection();
        await Db.OpenAsync(c, ct).ConfigureAwait(false);
        return Contiguous(id, await LoadAsync(c, null, id, ct).ConfigureAwait(false), expectedCount: null);
    }

    /// <summary>Leitura com a entidade travada: o log precisa ter todas as versões até a do controle.</summary>
    private async Task<List<EventRecord>> LoadInTransactionAsync(DbConnection c, DbTransaction tx, string id, long version, CancellationToken ct) =>
        Contiguous(id, await LoadAsync(c, tx, id, ct).ConfigureAwait(false), version);

    private async Task<List<EventRecord>> LoadAsync(DbConnection c, DbTransaction? tx, string id, CancellationToken ct)
    {
        if (!placement.IsSeparate)
            return await RelationalEventLog.ReadStreamInAsync(c, tx, Type, id, ct).ConfigureAwait(false);

        var pending = await Outbox.PendingAsync(c, Type, [id], ct, tx).ConfigureAwait(false);
        var stored = await log.ReadStreamAsync(Type, id, ct).ConfigureAwait(false);
        return stored.Concat(pending)
            .GroupBy(e => e.Version)
            .Select(g => g.OrderByDescending(e => e.Position).First())
            .OrderBy(e => e.Version)
            .ToList();
    }

    private List<EventRecord> Contiguous(string id, List<EventRecord> events, long? expectedCount)
    {
        for (var i = 0; i < events.Count; i++)
            if (events[i].Version != i + 1)
                throw new EventSourcingException($"{Type} {id}: faltam eventos no log (esperada a versão {i + 1}, encontrada {events[i].Version}).");
        if (expectedCount is { } n && events.Count != n)
            throw new EventSourcingException($"{Type} {id}: o controle está na versão {n}, mas o log tem {events.Count} eventos.");
        return events;
    }

    private TAggregate Rehydrate(IReadOnlyList<EventRecord> events, long upToVersion)
    {
        var aggregate = AggregateFactory<TAggregate>.Create();
        var es = (IEventSourcedAggregate)aggregate;
        foreach (var e in events)
        {
            if (e.Version > upToVersion) break;
            var data = registry.Deserialize(e.EventType, e.Data)
                ?? throw new EventSourcingException(
                    $"{Type} {e.StreamId} v{e.Version}: o evento '{e.EventType}' não está registrado nesta aplicação; sem ele não dá para " +
                    "reconstruir o agregado. Registre o tipo com AddEventTypesFromAssemblyContaining<T>().");
            es.LoadFromHistory(data, e.Version);
        }
        return aggregate;
    }

    private static string Text(TKey id) => InvariantText.Format(id)!;
}

/// <summary>Cria agregados pelo construtor sem parâmetros (público ou não).</summary>
internal static class AggregateFactory<TAggregate>
{
    private static readonly ConstructorInfo? Constructor =
        typeof(TAggregate).GetConstructor(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic, Type.EmptyTypes);

    public static bool CanCreate => Constructor is not null && !typeof(TAggregate).IsAbstract;

    public static TAggregate Create() => (TAggregate)Constructor!.Invoke(null);
}

/// <summary>Histórico do modo Event Sourcing: o estado de cada versão vem de reaplicar os eventos no agregado.</summary>
internal static class AggregateHistory
{
    public static HistoryShape<TState> Shape<TAggregate, TState>(string streamType) where TAggregate : IHasState<TState>, IEventSourcedAggregate =>
        new(streamType, new StateComparer<TState>(), () =>
        {
            var aggregate = AggregateFactory<TAggregate>.Create();
            return e =>
            {
                if (e.Data is null)
                    throw new EventSourcingException($"{streamType} {e.StreamId} v{e.Version}: o evento '{e.EventType}' não está registrado nesta aplicação.");
                aggregate.LoadFromHistory(e.Data, e.Version);
                return aggregate.ToState();
            };
        });
}
