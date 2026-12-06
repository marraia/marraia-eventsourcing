using System.Data.Common;
using System.Text.Json;
using Marraia.EventSourcing.Serialization;

namespace Marraia.EventSourcing.Relational.EventLog;

/// <summary><see cref="IEventLog"/> sobre a tabela <c>es_events</c> de um banco relacional.</summary>
internal sealed class RelationalEventLog(Func<DbConnection> connect, ISqlDialect sql) : IEventLog
{
    private const string Columns = """
        SELECT event_id, stream_type, stream_id, version, partition_key, event_type, schema_version,
               data, row_image, occurred_at, performed_by, correlation_id, causation_id, source, position
        FROM es_events
        """;

    public Task<IReadOnlyList<EventRecord>> ReadStreamAsync(string streamType, string streamId, CancellationToken cancellationToken) =>
        ReadAsync($"{Columns} WHERE stream_type = @t AND stream_id = @id ORDER BY version", cancellationToken,
            ("@t", streamType), ("@id", streamId));

    public Task<IReadOnlyList<EventRecord>> ReadPartitionAsync(string streamType, string partitionKey, CancellationToken cancellationToken) =>
        ReadAsync($"{Columns} WHERE stream_type = @t AND partition_key = @p ORDER BY stream_id, version", cancellationToken,
            ("@t", streamType), ("@p", partitionKey));

    public async Task<IReadOnlyList<EventRecord>> ReadStreamsAsync(string streamType, IReadOnlyCollection<string> streamIds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(streamIds);
        var all = new List<EventRecord>();
        foreach (var chunk in streamIds.Distinct().Chunk(500))
        {
            var names = chunk.Select((_, i) => "@id" + i).ToArray();
            all.AddRange(await ReadAsync($"{Columns} WHERE stream_type = @t AND stream_id IN ({string.Join(", ", names)}) ORDER BY stream_id, version",
                cancellationToken, [("@t", streamType), .. chunk.Select((id, i) => (names[i], (object?)id))]).ConfigureAwait(false));
        }
        return all;
    }

    public async Task<IEventLogWriter> OpenWriterAsync(CancellationToken cancellationToken)
    {
        var c = connect();
        try
        {
            await Db.OpenAsync(c, cancellationToken).ConfigureAwait(false);
            return new Writer(c, sql);
        }
        catch
        {
            await c.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    private const string InsertColumns = """
        INSERT INTO es_events (event_id, stream_type, stream_id, version, partition_key, event_type, schema_version,
                               data, metadata, row_image, occurred_at, performed_by, correlation_id, causation_id, source)
        VALUES
        """;

    /// <summary>INSERT em <c>es_events</c> (usado direto pelo journal no modo mesmo banco e pela entrega da outbox).</summary>
    public static Task InsertAsync(DbConnection c, DbTransaction? tx, EventRecord e, CancellationToken ct) =>
        Db.ExecuteAsync(c, tx, InsertColumns + " " + Row(""), ct, Parameters(e, ""));

    /// <summary>Um único INSERT com várias linhas (a entrega em lote).</summary>
    public static Task InsertManyAsync(DbConnection c, DbTransaction? tx, IReadOnlyList<EventRecord> records, CancellationToken ct) =>
        Db.ExecuteAsync(c, tx, InsertColumns + " " + string.Join(", ", records.Select((_, i) => Row("_" + i))), ct,
            [.. records.SelectMany((e, i) => Parameters(e, "_" + i))]);

    private static string Row(string s) =>
        $"(@eid{s}, @t{s}, @id{s}, @v{s}, @p{s}, @et{s}, @sv{s}, @data{s}, NULL, @img{s}, @at{s}, @by{s}, @corr{s}, @cause{s}, @src{s})";

    private static (string, object?)[] Parameters(EventRecord e, string s) =>
    [
        ("@eid" + s, e.EventId.ToString("D")), ("@t" + s, e.StreamType), ("@id" + s, e.StreamId), ("@v" + s, e.Version),
        ("@p" + s, e.PartitionKey), ("@et" + s, e.EventType), ("@sv" + s, e.SchemaVersion), ("@data" + s, e.Data),
        ("@img" + s, e.RowImage), ("@at" + s, Db.ToDb(e.OccurredAt)), ("@by" + s, e.PerformedBy), ("@corr" + s, e.CorrelationId),
        ("@cause" + s, e.CausationId), ("@src" + s, e.Source),
    ];

    public static string ToPayload(EventRecord record) => JsonSerializer.Serialize(record, EventJson.Options);

    public static EventRecord FromPayload(string payload) =>
        JsonSerializer.Deserialize<EventRecord>(payload, EventJson.Options) ?? throw new EventSourcingException("Evento inválido na outbox.");

    /// <summary>Eventos de uma entidade lidos numa conexão e transação já abertas (log no mesmo banco).</summary>
    public static Task<List<EventRecord>> ReadStreamInAsync(DbConnection c, DbTransaction? tx, string streamType, string streamId, CancellationToken ct) =>
        Db.ListAsync(c, tx, $"{Columns} WHERE stream_type = @t AND stream_id = @id ORDER BY version", Map, ct, ("@t", streamType), ("@id", streamId));

    private async Task<IReadOnlyList<EventRecord>> ReadAsync(string query, CancellationToken ct, params (string, object?)[] parameters)
    {
        await using var c = connect();
        await Db.OpenAsync(c, ct).ConfigureAwait(false);
        return await Db.ListAsync(c, null, query, Map, ct, parameters).ConfigureAwait(false);
    }

    private static EventRecord Map(DbDataReader r) => new(
        EventId: Db.Guid(r, 0),
        StreamType: Db.Text(r, 1)!,
        StreamId: Db.Text(r, 2)!,
        Version: Db.Long(r, 3),
        PartitionKey: Db.Text(r, 4),
        EventType: Db.Text(r, 5)!,
        SchemaVersion: Convert.ToInt32(r.GetValue(6), System.Globalization.CultureInfo.InvariantCulture),
        Data: Db.Text(r, 7)!,
        RowImage: Db.Text(r, 8),
        OccurredAt: Db.Utc(r, 9),
        PerformedBy: Db.Text(r, 10),
        CorrelationId: Db.Text(r, 11),
        CausationId: Db.Text(r, 12),
        Source: Db.Text(r, 13)!,
        Position: Db.Long(r, 14));

    private sealed class Writer(DbConnection c, ISqlDialect sql) : IEventLogWriter
    {
        public async Task AppendAsync(EventRecord record, CancellationToken cancellationToken)
        {
            try
            {
                await InsertAsync(c, null, record, cancellationToken).ConfigureAwait(false);
            }
            catch (DbException ex) when (sql.IsUniqueViolation(ex))
            {
                // Entrega repetida (ex.: o banco do estado caiu antes de marcar como entregue): o mesmo evento já está lá.
                var existing = await Db.ScalarAsync(c, null,
                    "SELECT event_id FROM es_events WHERE stream_type = @t AND stream_id = @id AND version = @v", cancellationToken,
                    ("@t", record.StreamType), ("@id", record.StreamId), ("@v", record.Version)).ConfigureAwait(false);
                if (existing switch { Guid g => g, byte[] b => new Guid(b), { } v => Guid.Parse(Convert.ToString(v, System.Globalization.CultureInfo.InvariantCulture)!), _ => Guid.Empty } == record.EventId)
                    return;
                throw new EventSourcingException(
                    $"O log já tem outro evento em {record.StreamType} {record.StreamId} versão {record.Version}. " +
                    "Dois bancos de estado gravando no mesmo log, ou o log foi alterado à mão.", ex);
            }
        }

        public async Task AppendBatchAsync(IReadOnlyList<EventRecord> records, CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(records);
            if (records.Count == 0) return;
            await using var tx = await c.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            await InsertManyAsync(c, tx, records, cancellationToken).ConfigureAwait(false);
            await tx.CommitAsync(cancellationToken).ConfigureAwait(false);   // sem commit, o DisposeAsync desfaz
        }

        public ValueTask DisposeAsync() => c.DisposeAsync();
    }
}

/// <summary>A outbox: eventos gravados na transação da aplicação, a caminho do log em outro banco.</summary>
internal static class Outbox
{
    public const string Destination = "event-log";

    public static Task EnqueueAsync(DbConnection c, DbTransaction tx, EventRecord record, CancellationToken ct) =>
        Db.ExecuteAsync(c, tx, """
            INSERT INTO es_outbox (destination, event_id, stream_type, stream_id, version, payload, created_at, available_at)
            VALUES (@d, @eid, @t, @id, @v, @payload, @at, @at)
            """, ct,
            ("@d", Destination), ("@eid", record.EventId.ToString("D")), ("@t", record.StreamType), ("@id", record.StreamId),
            ("@v", record.Version), ("@payload", RelationalEventLog.ToPayload(record)), ("@at", Db.ToDb(record.OccurredAt)));

    /// <summary>Eventos ainda não entregues (para o histórico não "esconder" o que acabou de ser gravado).</summary>
    public static async Task<List<EventRecord>> PendingAsync(DbConnection c, string streamType, IReadOnlyCollection<string>? streamIds, CancellationToken ct,
        DbTransaction? tx = null)
    {
        var filter = "";
        (string, object?)[] parameters = [("@d", Destination), ("@t", streamType)];
        if (streamIds is not null)
        {
            if (streamIds.Count == 0) return [];
            var names = streamIds.Select((_, i) => "@id" + i).ToArray();
            filter = $" AND stream_id IN ({string.Join(", ", names)})";
            parameters = [.. parameters, .. streamIds.Select((id, i) => (names[i], (object?)id))];
        }
        var payloads = await Db.ListAsync(c, tx,
            $"SELECT payload FROM es_outbox WHERE destination = @d AND delivered_at IS NULL AND stream_type = @t{filter} ORDER BY id",
            r => Db.Text(r, 0)!, ct, parameters).ConfigureAwait(false);
        return payloads.Select(RelationalEventLog.FromPayload).ToList();
    }
}
