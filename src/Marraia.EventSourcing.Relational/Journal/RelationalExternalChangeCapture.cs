using System.Data.Common;
using Marraia.EventSourcing.Journal;
using Marraia.EventSourcing.Relational.Connections;
using Microsoft.Extensions.Logging;

namespace Marraia.EventSourcing.Relational.Journal;

/// <summary>
/// Reconciliação por impressão digital: encontra linhas alteradas, apagadas ou incluídas direto no banco e registra
/// cada uma como evento, numa transação própria por linha.
/// </summary>
internal sealed partial class RelationalExternalChangeCapture<TState, TKey>(
    JournalEngine<TState, TKey> engine,
    ISqlDialect sql,
    TableInfoCache tables,
    IEventStoreConnections connections,
    TimeProvider time,
    ILogger<RelationalExternalChangeCapture<TState, TKey>> logger) : IExternalChangeCapture where TKey : notnull
{
    private JournalDefinition<TState, TKey> Def => engine.Definition;

    public string StreamType => Def.StreamType;

    public async Task<CaptureResult> ReconcileAsync(CancellationToken cancellationToken = default)
    {
        await using var c = connections.CreateConnection();
        await Db.OpenAsync(c, cancellationToken).ConfigureAwait(false);
        var baseline = await Settings.BaselineCompletedAsync(c, null, StreamType, cancellationToken).ConfigureAwait(false);

        var candidates = await CandidatesAsync(c, includeNewRows: baseline, cancellationToken).ConfigureAwait(false);
        return await ProcessAsync(c, candidates, baseline, cancellationToken).ConfigureAwait(false);
    }

    public async Task<CaptureResult> ImportBaselineAsync(CancellationToken cancellationToken = default)
    {
        await using var c = connections.CreateConnection();
        await Db.OpenAsync(c, cancellationToken).ConfigureAwait(false);
        if (await Settings.BaselineCompletedAsync(c, null, StreamType, cancellationToken).ConfigureAwait(false))
            return new CaptureResult(0, 0, 0);

        int inspected = 0, recorded = 0, failed = 0;
        while (true)
        {
            var batch = await NewRowsAsync(c, cancellationToken).ConfigureAwait(false);
            if (batch.Count == 0) break;
            var result = await ProcessAsync(c, batch, baselineCompleted: false, cancellationToken).ConfigureAwait(false);
            inspected += result.Inspected; recorded += result.Recorded; failed += result.Failed;
            if (result.Recorded == 0) break;   // tudo falhou neste lote: evita laço infinito
        }

        if (failed == 0)
            await Db.ExecuteAsync(c, null, "INSERT INTO es_settings (name, value, updated_at) VALUES (@n, @v, @at)", cancellationToken,
                ("@n", Settings.BaselineKey(StreamType)), ("@v", time.GetUtcNow().ToString("O")), ("@at", Db.ToDb(time.GetUtcNow()))).ConfigureAwait(false);
        return new CaptureResult(inspected, recorded, failed);
    }

    private async Task<CaptureResult> ProcessAsync(DbConnection c, List<string> ids, bool baselineCompleted, CancellationToken ct)
    {
        int recorded = 0, failed = 0;
        foreach (var raw in ids)
        {
            try
            {
                // Normaliza pela chave (ex.: GUID gravado em maiúsculas vira o mesmo texto que a aplicação usa).
                var id = JournalDefinition<TState, TKey>.KeyToText(JournalDefinition<TState, TKey>.KeyFromText(raw));
                await using var tx = await c.BeginTransactionAsync(ct).ConfigureAwait(false);
                var (_, wrote) = await engine.SyncAsync(c, tx, id, baselineCompleted, source => Settings.External(time, source), ct).ConfigureAwait(false);
                await tx.CommitAsync(ct).ConfigureAwait(false);
                if (wrote) recorded++;
            }
            catch (Exception ex) when (ex is DbException or EventSourcingException or FormatException)
            {
                failed++;
                LogFailure(logger, ex, StreamType, raw);
            }
        }
        return new CaptureResult(ids.Count, recorded, failed);
    }

    private async Task<List<string>> CandidatesAsync(DbConnection c, bool includeNewRows, CancellationToken ct)
    {
        var table = await tables.GetAsync(sql, c, null, Def.Table, ct).ConfigureAwait(false);
        var key = table.Columns[Def.Key.Column];
        var t = sql.Quote(Def.Table);
        var k = sql.Quote(Def.Key.Column);
        var join = sql.KeyJoin("t", key, "s.stream_id");
        var hash = sql.RowHash("t", Def.HashColumns);

        var ids = await Db.ListAsync(c, null, $"""
            SELECT s.stream_id FROM es_streams s LEFT JOIN {t} t ON {join}
            WHERE s.stream_type = @t AND s.status = 'active' AND (t.{k} IS NULL OR s.row_hash IS NULL OR {hash} <> s.row_hash)
            {sql.Limit(Def.BatchSize)}
            """, r => Db.Text(r, 0)!, ct, ("@t", StreamType)).ConfigureAwait(false);

        ids.AddRange(await Db.ListAsync(c, null, $"""
            SELECT s.stream_id FROM es_streams s JOIN {t} t ON {join}
            WHERE s.stream_type = @t AND s.status = 'deleted'
            {sql.Limit(Def.BatchSize)}
            """, r => Db.Text(r, 0)!, ct, ("@t", StreamType)).ConfigureAwait(false));

        if (includeNewRows) ids.AddRange(await NewRowsAsync(c, ct).ConfigureAwait(false));
        return ids.Distinct().ToList();
    }

    private async Task<List<string>> NewRowsAsync(DbConnection c, CancellationToken ct)
    {
        var table = await tables.GetAsync(sql, c, null, Def.Table, ct).ConfigureAwait(false);
        var key = table.Columns[Def.Key.Column];
        return await Db.ListAsync(c, null, $"""
            SELECT {sql.KeyAsText("t", key)} FROM {sql.Quote(Def.Table)} t
            LEFT JOIN es_streams s ON s.stream_type = @t AND {sql.KeyJoin("t", key, "s.stream_id")}
            WHERE s.stream_id IS NULL
            {sql.Limit(Def.BatchSize)}
            """, r => Db.Text(r, 0)!, ct, ("@t", StreamType)).ConfigureAwait(false);
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Falha ao reconciliar {StreamType} {Id}; será tentado no próximo ciclo.")]
    private static partial void LogFailure(ILogger logger, Exception ex, string streamType, string id);
}
