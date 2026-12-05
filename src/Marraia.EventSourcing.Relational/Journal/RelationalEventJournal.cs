using System.Data.Common;
using Marraia.EventSourcing.Events;
using Marraia.EventSourcing.Journal;
using Marraia.EventSourcing.Metadata;
using Marraia.EventSourcing.Relational.Connections;

namespace Marraia.EventSourcing.Relational.Journal;

internal static class Settings
{
    public static string BaselineKey(string streamType) => $"baseline_completed:{streamType}";

    public static async Task<bool> BaselineCompletedAsync(DbConnection c, DbTransaction? tx, string streamType, CancellationToken ct) =>
        await Db.ScalarAsync(c, tx, "SELECT value FROM es_settings WHERE name = @n", ct, ("@n", BaselineKey(streamType))).ConfigureAwait(false) is not null;

    public static EventMetadata External(TimeProvider time, string source) => new(
        time.GetUtcNow(),
        source == EventSources.Import ? "initial-load" : "legacy-system",
        $"{source}-{Guid.CreateVersion7():N}", null, source);
}

/// <summary>Implementação relacional de <see cref="IEventJournal{TState, TKey}"/>.</summary>
internal sealed class RelationalEventJournal<TState, TKey>(
    JournalEngine<TState, TKey> engine,
    IEventStoreConnections connections,
    EventMetadataFactory metadata,
    TimeProvider time) : IEventJournal<TState, TKey> where TKey : notnull
{
    private string Type => engine.Definition.StreamType;

    public Task<long> RecordAsync(TKey id, IDomainEvent domainEvent, long? expectedVersion = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(domainEvent);
        var tx = RequireTransaction(nameof(RecordAsync));
        return engine.RecordAsync(tx.Connection!, tx, Text(id), domainEvent, expectedVersion, metadata.Create(), cancellationToken);
    }

    public Task<long> RestoreRowAsync(TKey id, IDomainEvent restoredEvent, long? expectedVersion = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(restoredEvent);
        var tx = RequireTransaction(nameof(RestoreRowAsync));
        return engine.RestoreRowAsync(tx.Connection!, tx, Text(id), restoredEvent, expectedVersion, metadata.Create(), cancellationToken);
    }

    public async Task<long?> SyncAsync(TKey id, CancellationToken cancellationToken = default)
    {
        if (connections.GetAmbientTransaction() is { } tx)
            return await SyncInAsync(tx.Connection!, tx, Text(id), cancellationToken).ConfigureAwait(false);

        await using var c = connections.CreateConnection();
        await Db.OpenAsync(c, cancellationToken).ConfigureAwait(false);
        await using var own = await c.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        var version = await SyncInAsync(c, own, Text(id), cancellationToken).ConfigureAwait(false);
        await own.CommitAsync(cancellationToken).ConfigureAwait(false);
        return version;
    }

    public async Task<IReadOnlyDictionary<string, string?>?> GetLastRowAsync(TKey id, CancellationToken cancellationToken = default)
    {
        await using var c = connections.CreateConnection();
        await Db.OpenAsync(c, cancellationToken).ConfigureAwait(false);
        var json = await Db.ScalarAsync(c, null, "SELECT row_image FROM es_streams WHERE stream_type = @t AND stream_id = @id", cancellationToken,
            ("@t", Type), ("@id", Text(id))).ConfigureAwait(false);
        return JournalEngine<TState, TKey>.Deserialize(json as string);
    }

    public async Task<IReadOnlyDictionary<TKey, long>> GetVersionsAsync(IReadOnlyCollection<TKey> ids, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(ids);
        var result = new Dictionary<TKey, long>();
        if (ids.Count == 0) return result;

        await using var c = connections.CreateConnection();
        await Db.OpenAsync(c, cancellationToken).ConfigureAwait(false);
        foreach (var chunk in ids.Select(Text).Distinct().Chunk(500))
        {
            var names = chunk.Select((_, i) => "@id" + i).ToArray();
            var rows = await Db.ListAsync(c, null,
                $"SELECT stream_id, version FROM es_streams WHERE stream_type = @t AND stream_id IN ({string.Join(", ", names)})",
                r => (Db.Text(r, 0)!, Db.Long(r, 1)), cancellationToken,
                [("@t", Type), .. chunk.Select((id, i) => (names[i], (object?)id))]).ConfigureAwait(false);
            foreach (var (id, version) in rows) result[JournalDefinition<TState, TKey>.KeyFromText(id)] = version;
        }
        return result;
    }

    private async Task<long?> SyncInAsync(DbConnection c, DbTransaction tx, string id, CancellationToken ct)
    {
        var baseline = await Settings.BaselineCompletedAsync(c, tx, Type, ct).ConfigureAwait(false);
        var (version, _) = await engine.SyncAsync(c, tx, id, baseline, source => Settings.External(time, source), ct).ConfigureAwait(false);
        return version;
    }

    private DbTransaction RequireTransaction(string operation) =>
        connections.GetAmbientTransaction() is { Connection: not null } tx
            ? tx
            : throw new EventSourcingUsageException(
                $"{operation} precisa de uma transação aberta pela aplicação (a mesma em que a tabela '{engine.Definition.Table}' é gravada). " +
                "Com Marraia.MySql, chame dentro de unitOfWork.BeginTransaction(); sem ponte, use IEventStoreTransaction.Enlist(transação). " +
                "Gravar o evento fora da transação da tabela pode perder histórico.");

    private static string Text(TKey id) => JournalDefinition<TState, TKey>.KeyToText(id);
}
