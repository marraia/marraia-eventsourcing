using System.Collections.Concurrent;
using System.Data.Common;
using System.Text.Json;
using Marraia.EventSourcing.Events;
using Marraia.EventSourcing.Events.Builtin;
using Marraia.EventSourcing.Relational.EventLog;
using Marraia.EventSourcing.Relational.Schema;
using Marraia.EventSourcing.Serialization;
using Marraia.EventSourcing.Text;

namespace Marraia.EventSourcing.Relational.Journal;

/// <summary>Registro de controle de uma entidade (<c>es_streams</c>).</summary>
internal sealed record StreamRow(long Version, bool IsDeleted, string? RowHash, string? RowImageJson);

/// <summary>Linha atual da tabela, com a impressão digital calculada pelo banco.</summary>
internal sealed record RowRead(Dictionary<string, string?> Image, string Hash);

/// <summary>Cache da estrutura das tabelas existentes (lida uma vez, no startup ou no primeiro uso).</summary>
public sealed class TableInfoCache
{
    private readonly ConcurrentDictionary<string, TableInfo> _tables = new(StringComparer.OrdinalIgnoreCase);

    internal async Task<TableInfo> GetAsync(ISqlDialect dialect, DbConnection connection, DbTransaction? tx, string table, CancellationToken ct)
    {
        if (_tables.TryGetValue(table, out var info)) return info;
        _ = tx;
        info = await dialect.LoadTableAsync(connection, table, ct).ConfigureAwait(false)
            ?? throw new EventSourcingUsageException($"A tabela '{table}' não existe no banco.");
        return _tables.GetOrAdd(table, info);
    }
}

/// <summary>
/// Operações do modo Histórico de eventos sobre uma conexão e transação já abertas. Toda a lógica de regras
/// (ordem, existência, versão) fica aqui; o journal público e a reconciliação só escolhem a transação.
/// </summary>
internal sealed class JournalEngine<TState, TKey> where TKey : notnull
{
    private const string HashColumnAlias = "es__row_hash";
    private readonly JournalDefinition<TState, TKey> _def;
    private readonly ISqlDialect _sql;
    private readonly EventTypeRegistry _registry;
    private readonly TableInfoCache _tables;
    private readonly EventLogPlacement _placement;

    public JournalEngine(JournalDefinition<TState, TKey> definition, ISqlDialect dialect, EventTypeRegistry registry, TableInfoCache tables,
        EventLogPlacement placement)
    {
        _def = definition;
        _sql = dialect;
        _registry = registry;
        _tables = tables;
        _placement = placement;
    }

    public JournalDefinition<TState, TKey> Definition => _def;

    private string Table => _sql.Quote(_def.Table);
    private string KeyColumn => _sql.Quote(_def.Key.Column);

    public async Task<StreamRow?> LockStreamAsync(DbConnection c, DbTransaction tx, string id, CancellationToken ct)
    {
        var rows = await Db.ListAsync(c, tx,
            "SELECT version, status, row_hash, row_image FROM es_streams WHERE stream_type = @t AND stream_id = @id FOR UPDATE",
            r => new StreamRow(Db.Long(r, 0), Db.Text(r, 1) == "deleted", Db.Text(r, 2), Db.Text(r, 3)),
            ct, ("@t", _def.StreamType), ("@id", id)).ConfigureAwait(false);
        return rows.Count == 0 ? null : rows[0];
    }

    public async Task<RowRead?> ReadRowAsync(DbConnection c, DbTransaction? tx, string id, bool forUpdate, CancellationToken ct)
    {
        var sql = $"SELECT t.*, {_sql.RowHash("t", _def.HashColumns)} AS {HashColumnAlias} FROM {Table} t WHERE t.{KeyColumn} = @id"
                  + (forUpdate ? " FOR UPDATE" : "");
        await using var cmd = Db.Command(c, tx, sql, ("@id", id));
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false)) return null;

        var image = new Dictionary<string, string?>(StringComparer.Ordinal);
        string hash = "";
        for (var i = 0; i < reader.FieldCount; i++)
        {
            var name = reader.GetName(i);
            if (name == HashColumnAlias) { hash = Db.Text(reader, i) ?? ""; continue; }
            image[name] = reader.IsDBNull(i) ? null : InvariantText.Format(reader.GetValue(i), reader.GetDataTypeName(i));
        }
        return new RowRead(image, hash);
    }

    /// <summary>
    /// Grava um evento. <paramref name="row"/> é a linha depois da mudança (na exclusão, a linha antes do DELETE;
    /// na exclusão detectada por fora, a última cópia conhecida).
    /// </summary>
    public async Task<long> AppendAsync(DbConnection c, DbTransaction tx, string id, StreamRow? stream, IDomainEvent domainEvent,
        IReadOnlyDictionary<string, string?> row, string? rowHash, EventMetadata metadata, CancellationToken ct)
    {
        var info = _registry.Get(domainEvent);
        var version = (stream?.Version ?? 0) + 1;
        var deleted = info.Kind == ChangeKind.Deleted;
        var imageJson = JsonSerializer.Serialize(row, EventJson.Options);
        var partition = _def.Partition is null ? null : row.GetValueOrDefault(_def.Partition.Column);
        var occurredAt = Db.ToDb(metadata.OccurredAt);

        var record = new EventRecord(Guid.NewGuid(), _def.StreamType, id, version, partition, info.Name, info.Version,
            EventTypeRegistry.Serialize(domainEvent), imageJson, new DateTimeOffset(occurredAt), metadata.PerformedBy,
            metadata.CorrelationId, metadata.CausationId, metadata.Source);

        try
        {
            // Mesmo banco: o evento vai direto para es_events. Outro banco: vai para a outbox, na mesma transação,
            // e o OutboxDeliveryWorker leva ao log em segundos.
            if (_placement.IsSeparate)
                await Outbox.EnqueueAsync(c, tx, record, ct).ConfigureAwait(false);
            else
                await RelationalEventLog.InsertAsync(c, tx, record, ct).ConfigureAwait(false);

            if (stream is null)
            {
                await Db.ExecuteAsync(c, tx, """
                    INSERT INTO es_streams (stream_type, stream_id, partition_key, version, status, row_hash, hash_version, row_image, created_at, updated_at)
                    VALUES (@t, @id, @p, @v, @s, @h, 1, @img, @at, @at)
                    """, ct,
                    ("@t", _def.StreamType), ("@id", id), ("@p", partition), ("@v", version), ("@s", deleted ? "deleted" : "active"),
                    ("@h", deleted ? null : rowHash), ("@img", imageJson), ("@at", occurredAt)).ConfigureAwait(false);
            }
            else
            {
                var updated = await Db.ExecuteAsync(c, tx, """
                    UPDATE es_streams SET version = @v, status = @s, row_hash = @h, hash_version = 1, row_image = @img,
                                          partition_key = @p, updated_at = @at
                    WHERE stream_type = @t AND stream_id = @id AND version = @prev
                    """, ct,
                    ("@v", version), ("@s", deleted ? "deleted" : "active"), ("@h", deleted ? null : rowHash), ("@img", imageJson),
                    ("@p", partition), ("@at", occurredAt), ("@t", _def.StreamType), ("@id", id), ("@prev", stream.Version)).ConfigureAwait(false);
                if (updated != 1) throw new ConcurrencyException(_def.StreamType, id, stream.Version, version);
            }
        }
        catch (DbException ex) when (_sql.IsUniqueViolation(ex))
        {
            throw new ConcurrencyException(_def.StreamType, id, stream?.Version ?? 0, version);
        }

        return version;
    }

    /// <summary>Regras do <c>RecordAsync</c>: valida a ordem e o estado antes de gravar.</summary>
    public async Task<long> RecordAsync(DbConnection c, DbTransaction tx, string id, IDomainEvent domainEvent, long? expectedVersion,
        EventMetadata metadata, CancellationToken ct)
    {
        var kind = _registry.Get(domainEvent).Kind;
        var stream = await LockStreamAsync(c, tx, id, ct).ConfigureAwait(false);
        var row = await ReadRowAsync(c, tx, id, forUpdate: true, ct).ConfigureAwait(false);
        var name = domainEvent.GetType().Name;

        switch (kind)
        {
            case ChangeKind.Created or ChangeKind.Imported:
                if (stream is { IsDeleted: false })
                    throw new EventSourcingUsageException($"{_def.StreamType} {id} já tem histórico; {name} (Kind={kind}) só vale para uma entidade nova.");
                // Kind=Created num stream excluído = o id foi reutilizado por outra entidade: novo ciclo de vida.
                // Para trazer de volta a MESMA entidade, o caminho é Kind=Restored ou RestoreRowAsync.
                if (stream is { IsDeleted: true } && kind == ChangeKind.Imported)
                    throw new EventSourcingUsageException($"{_def.StreamType} {id} está excluído; a carga inicial não se aplica. Para trazer de volta use um evento Kind=Restored ou RestoreRowAsync.");
                break;
            case ChangeKind.Restored:
                if (stream is not { IsDeleted: true })
                    throw new EventSourcingUsageException($"{_def.StreamType} {id} não está excluído; {name} (Kind=Restored) não se aplica.");
                break;
            default:
                if (stream is null)
                    throw row is null
                        ? new StreamNotFoundException(_def.StreamType, id)
                        : new EventSourcingUsageException($"{_def.StreamType} {id} existe na tabela mas não tem histórico. Rode a carga inicial (ImportBaselineAsync) ou chame SyncAsync antes.");
                if (stream.IsDeleted)
                    throw new StreamNotFoundException(_def.StreamType, id);
                break;
        }

        if (row is null)
            throw new EventSourcingUsageException(kind == ChangeKind.Deleted
                ? $"A linha {id} de '{_def.Table}' não existe. Na exclusão, chame RecordAsync ANTES do DELETE, na mesma transação: a biblioteca precisa ler a linha para guardar a cópia."
                : $"A linha {id} de '{_def.Table}' não existe. Grave a tabela antes de chamar RecordAsync ({name}), na mesma transação.");

        if (expectedVersion is { } expected && expected != (stream?.Version ?? 0))
            throw new ConcurrencyException(_def.StreamType, id, expected, stream?.Version ?? 0);

        return await AppendAsync(c, tx, id, stream, domainEvent, row.Image, row.Hash, metadata, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Compara a linha com o histórico e registra a mudança externa, se houver.
    /// Retorna a versão atual (ou <c>null</c> se não existe em lugar nenhum) e se gravou algo.
    /// </summary>
    public async Task<(long? Version, bool Recorded)> SyncAsync(DbConnection c, DbTransaction tx, string id, bool baselineCompleted,
        Func<string, EventMetadata> metadataFor, CancellationToken ct)
    {
        var stream = await LockStreamAsync(c, tx, id, ct).ConfigureAwait(false);
        var row = await ReadRowAsync(c, tx, id, forUpdate: true, ct).ConfigureAwait(false);

        switch (stream, row)
        {
            case (null, null):
                return (null, false);

            case (null, not null):
                var (evt, source) = baselineCompleted
                    ? ((IDomainEvent)new RowRegisteredExternally(), EventSources.Legacy)
                    : (new RowImported(), EventSources.Import);
                return (await AppendAsync(c, tx, id, null, evt, row.Image, row.Hash, metadataFor(source), ct).ConfigureAwait(false), true);

            case ({ IsDeleted: false }, null):
                var last = Deserialize(stream.RowImageJson) ?? new Dictionary<string, string?>();
                return (await AppendAsync(c, tx, id, stream, new RowDeletedExternally(), last, null, metadataFor(EventSources.Legacy), ct).ConfigureAwait(false), true);

            case ({ IsDeleted: false }, not null) when stream.RowHash != row.Hash:
                return (await AppendAsync(c, tx, id, stream, new RowChangedExternally(), row.Image, row.Hash, metadataFor(EventSources.Legacy), ct).ConfigureAwait(false), true);

            case ({ IsDeleted: true }, not null):
                // Linha com o id de uma entidade excluída: é OUTRA entidade reutilizando o id (TRUNCATE, backup,
                // contador reposto), não uma restauração. Abre um novo ciclo de vida em vez de continuar o antigo.
                return (await AppendAsync(c, tx, id, stream, new RowIdReused(), row.Image, row.Hash, metadataFor(EventSources.Legacy), ct).ConfigureAwait(false), true);

            default:
                return (stream.Version, false);
        }
    }

    /// <summary>Recria a linha excluída a partir da última cópia e grava o evento de restauração.</summary>
    public async Task<long> RestoreRowAsync(DbConnection c, DbTransaction tx, string id, IDomainEvent restoredEvent, long? expectedVersion,
        EventMetadata metadata, CancellationToken ct)
    {
        if (_registry.Get(restoredEvent).Kind != ChangeKind.Restored)
            throw new EventSourcingUsageException($"RestoreRowAsync exige um evento com Kind = Restored ({restoredEvent.GetType().Name} não é).");

        var stream = await LockStreamAsync(c, tx, id, ct).ConfigureAwait(false)
            ?? throw new StreamNotFoundException(_def.StreamType, id);
        if (!stream.IsDeleted)
            throw new EventSourcingUsageException($"{_def.StreamType} {id} não está excluído.");
        if (expectedVersion is { } expected && expected != stream.Version)
            throw new ConcurrencyException(_def.StreamType, id, expected, stream.Version);
        if (await ReadRowAsync(c, tx, id, forUpdate: true, ct).ConfigureAwait(false) is not null)
            throw new EventSourcingUsageException($"A linha {id} já existe em '{_def.Table}'. Use RecordAsync com Kind=Restored.");

        var image = Deserialize(stream.RowImageJson)
            ?? throw new EventSourcingUsageException($"{_def.StreamType} {id} não tem cópia da linha para restaurar.");
        var table = await _tables.GetAsync(_sql, c, tx, _def.Table, ct).ConfigureAwait(false);
        var columns = image.Keys.Where(k => table.Columns.ContainsKey(k)).ToList();
        var sql = $"INSERT INTO {Table} ({string.Join(", ", columns.Select(_sql.Quote))}) VALUES ({string.Join(", ", columns.Select((_, i) => "@c" + i))})";
        await Db.ExecuteAsync(c, tx, sql, ct,
            columns.Select((col, i) => ("@c" + i, _sql.ToColumnValue(image[col], table.Columns[col]))).ToArray()).ConfigureAwait(false);

        var row = await ReadRowAsync(c, tx, id, forUpdate: true, ct).ConfigureAwait(false)
            ?? throw new EventSourcingException($"A linha {id} não foi recriada.");
        return await AppendAsync(c, tx, id, stream, restoredEvent, row.Image, row.Hash, metadata, ct).ConfigureAwait(false);
    }

    public static Dictionary<string, string?>? Deserialize(string? json) =>
        json is null ? null : JsonSerializer.Deserialize<Dictionary<string, string?>>(json, EventJson.Options);
}
