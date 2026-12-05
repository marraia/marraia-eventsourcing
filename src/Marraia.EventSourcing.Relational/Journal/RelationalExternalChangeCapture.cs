using System.Data.Common;
using Marraia.EventSourcing.Journal;
using Marraia.EventSourcing.Relational.Connections;
using Microsoft.Extensions.Logging;

namespace Marraia.EventSourcing.Relational.Journal;

/// <summary>
/// Reconciliação por impressão digital: encontra linhas alteradas, apagadas ou incluídas direto no banco e registra
/// cada uma como evento.
/// </summary>
/// <remarks>
/// <para>Cada chamada faz a <b>passada completa</b> da tabela, no mesmo ciclo: nada fica para o ciclo seguinte.
/// A leitura é feita em blocos pela chave (consultas curtas, sem segurar o banco) e em dois lados:
/// a tabela (alterações, inclusões e ids reutilizados) e o controle <c>es_streams</c> (exclusões).</para>
/// <para>As mudanças encontradas são gravadas em lotes de <see cref="WriteBatch"/> linhas por transação; se um lote
/// falha, ele é repetido linha a linha e só a linha com problema fica para o próximo ciclo.</para>
/// <para>Só uma instância da aplicação reconcilia cada tabela por vez (trava no banco); as outras pulam o ciclo.</para>
/// </remarks>
internal sealed partial class RelationalExternalChangeCapture<TState, TKey>(
    JournalEngine<TState, TKey> engine,
    ISqlDialect sql,
    TableInfoCache tables,
    IEventStoreConnections connections,
    TimeProvider time,
    ILogger<RelationalExternalChangeCapture<TState, TKey>> logger) : IExternalChangeCapture where TKey : notnull
{
    /// <summary>Linhas gravadas por transação: curto o bastante para não segurar travas da aplicação.</summary>
    internal const int WriteBatch = 100;

    /// <summary>
    /// Conexões gravando ao mesmo tempo. Cada linha tem a sua trava (<c>es_streams</c>), então lotes de linhas
    /// diferentes podem ser gravados em paralelo sem risco de ordem.
    /// </summary>
    internal const int WriteParallelism = 4;

    private JournalDefinition<TState, TKey> Def => engine.Definition;
    private string LockName => "es_reconcile:" + StreamType;

    public string StreamType => Def.StreamType;

    public async Task<CaptureResult> ReconcileAsync(CancellationToken cancellationToken = default)
    {
        await using var c = connections.CreateConnection();
        await Db.OpenAsync(c, cancellationToken).ConfigureAwait(false);
        if (!await sql.TryLockAsync(c, LockName, cancellationToken).ConfigureAwait(false))
            return new CaptureResult(0, 0, 0);   // outra instância está reconciliando esta tabela
        try
        {
            var baseline = await Settings.BaselineCompletedAsync(c, null, StreamType, cancellationToken).ConfigureAwait(false);
            var total = new Counter();
            // Os dois lados rodam ao mesmo tempo, cada um na sua conexão (a trava fica na conexão c).
            // Antes da carga inicial, linha sem histórico não é "incluída por fora": fica para ImportBaselineAsync.
            await Task.WhenAll(
                WithConnectionAsync(s => ScanTableAsync(s, baseline, includeNewRows: baseline, total, cancellationToken), cancellationToken),
                WithConnectionAsync(s => ScanStreamsAsync(s, baseline, total, cancellationToken), cancellationToken)).ConfigureAwait(false);
            return total.Result;
        }
        finally
        {
            await sql.UnlockAsync(c, LockName, CancellationToken.None).ConfigureAwait(false);
        }
    }

    public async Task<CaptureResult> ImportBaselineAsync(CancellationToken cancellationToken = default)
    {
        await using var c = connections.CreateConnection();
        await Db.OpenAsync(c, cancellationToken).ConfigureAwait(false);
        if (await Settings.BaselineCompletedAsync(c, null, StreamType, cancellationToken).ConfigureAwait(false))
            return new CaptureResult(0, 0, 0);
        if (!await sql.TryLockAsync(c, LockName, cancellationToken).ConfigureAwait(false))
            return new CaptureResult(0, 0, 0);   // outra instância está importando
        try
        {
            if (await Settings.BaselineCompletedAsync(c, null, StreamType, cancellationToken).ConfigureAwait(false))
                return new CaptureResult(0, 0, 0);

            // Só a passada pela tabela: cada linha sem histórico ganha o evento es-row-imported.
            var total = new Counter();
            await ScanTableAsync(c, baselineCompleted: false, includeNewRows: true, total, cancellationToken).ConfigureAwait(false);

            if (total.Failed == 0)
                await Db.ExecuteAsync(c, null, "INSERT INTO es_settings (name, value, updated_at) VALUES (@n, @v, @at)", cancellationToken,
                    ("@n", Settings.BaselineKey(StreamType)), ("@v", time.GetUtcNow().ToString("O")), ("@at", Db.ToDb(time.GetUtcNow()))).ConfigureAwait(false);
            return total.Result;
        }
        finally
        {
            await sql.UnlockAsync(c, LockName, CancellationToken.None).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Lado da tabela, em blocos pela chave. A comparação da impressão digital é feita no banco (junção pelo índice de
    /// <c>es_streams</c>): só voltam as linhas a registrar. Sem controle = linha nova (ou carga inicial);
    /// controle excluído = id reutilizado; impressão diferente = alterada.
    /// </summary>
    private async Task ScanTableAsync(DbConnection c, bool baselineCompleted, bool includeNewRows, Counter total, CancellationToken ct)
    {
        var table = await tables.GetAsync(sql, c, null, Def.Table, ct).ConfigureAwait(false);
        var key = table.Columns[Def.Key.Column];
        var t = sql.Quote(Def.Table);
        var k = "t." + sql.Quote(Def.Key.Column);
        var join = "s.stream_id = " + sql.KeyAsStreamId("t", key, lowerCase: typeof(TKey) == typeof(Guid));
        var differs = $"s.status = 'deleted' OR s.row_hash IS NULL OR s.row_hash <> {sql.RowHash("t", Def.HashColumns)}";
        var condition = includeNewRows ? $"s.stream_id IS NULL OR {differs}" : $"s.stream_id IS NOT NULL AND ({differs})";
        object? last = null;
        var pending = new List<string>();

        while (true)
        {
            var after = last is null ? "" : $"WHERE {k} > @last";
            (string, object?)[] lastArg = last is null ? [] : [("@last", last)];

            // Limite superior do bloco (consulta só no índice da chave).
            var bounds = await Db.ListAsync(c, null,
                $"SELECT MAX(x.k), COUNT(*) FROM (SELECT {k} AS k FROM {t} t {after} ORDER BY {k} {sql.Limit(Def.BatchSize)}) x",
                r => (Upper: r.IsDBNull(0) ? null : r.GetValue(0), Count: Db.Long(r, 1)), ct, lastArg).ConfigureAwait(false);
            var (upper, count) = bounds[0];
            if (count == 0 || upper is null) break;

            var ids = await Db.ListAsync(c, null, $"""
                SELECT {sql.KeyAsText("t", key)} FROM {t} t
                LEFT JOIN es_streams s ON s.stream_type = @st AND {join}
                WHERE {(last is null ? "" : $"{k} > @last AND ")}{k} <= @upper AND ({condition})
                """, r => Normalize(Db.Text(r, 0)!), ct, [.. lastArg, ("@upper", upper), ("@st", StreamType)]).ConfigureAwait(false);

            Interlocked.Add(ref total.Inspected, (int)count);
            pending.AddRange(ids);
            if (pending.Count >= FlushAt) pending = await FlushAsync(c, pending, baselineCompleted, total, ct).ConfigureAwait(false);

            last = upper;
            if (count < Def.BatchSize) break;
        }
        await FlushAsync(c, pending, baselineCompleted, total, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Lado do controle, em blocos pela chave de <c>es_streams</c>: entidades ativas cuja linha sumiu da tabela foram
    /// excluídas por fora. A junção usa o índice da tabela.
    /// </summary>
    private async Task ScanStreamsAsync(DbConnection c, bool baselineCompleted, Counter total, CancellationToken ct)
    {
        var table = await tables.GetAsync(sql, c, null, Def.Table, ct).ConfigureAwait(false);
        var key = table.Columns[Def.Key.Column];
        var k = "t." + sql.Quote(Def.Key.Column);
        string? last = null;
        var pending = new List<string>();

        while (true)
        {
            var rows = await Db.ListAsync(c, null, $"""
                SELECT s.stream_id, {k} IS NULL
                FROM (SELECT stream_id FROM es_streams
                      WHERE stream_type = @st AND status = 'active' {(last is null ? "" : "AND stream_id > @last")}
                      ORDER BY stream_id {sql.Limit(Def.BatchSize)}) s
                LEFT JOIN {sql.Quote(Def.Table)} t ON {sql.KeyJoin("t", key, "s.stream_id")}
                ORDER BY s.stream_id
                """, r => (Id: Db.Text(r, 0)!, Missing: Db.Long(r, 1) == 1), ct,
                last is null ? [("@st", StreamType)] : [("@st", StreamType), ("@last", last)]).ConfigureAwait(false);
            if (rows.Count == 0) break;
            last = rows[^1].Id;

            pending.AddRange(rows.Where(r => r.Missing).Select(r => r.Id));
            if (pending.Count >= FlushAt) pending = await FlushAsync(c, pending, baselineCompleted, total, ct).ConfigureAwait(false);

            if (rows.Count < Def.BatchSize) break;
        }
        await FlushAsync(c, pending, baselineCompleted, total, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// As mudanças encontradas se acumulam entre as leituras e são gravadas quando dá para ocupar todas as conexões
    /// (mudanças espalhadas pela tabela rendem poucas por leitura). A passada continua terminando no mesmo ciclo.
    /// </summary>
    private const int FlushAt = WriteBatch * WriteParallelism;

    private async Task<List<string>> FlushAsync(DbConnection c, List<string> ids, bool baselineCompleted, Counter total, CancellationToken ct)
    {
        await ProcessAsync(c, ids, baselineCompleted, total, ct).ConfigureAwait(false);
        return [];
    }

    /// <summary>
    /// Grava as mudanças em lotes: várias linhas por transação (menos idas ao banco). Se o lote falha, desfaz e repete
    /// linha a linha; a linha que continuar falhando é contada e fica para o próximo ciclo.
    /// </summary>
    private async Task ProcessAsync(DbConnection c, List<string> ids, bool baselineCompleted, Counter total, CancellationToken ct)
    {
        if (ids.Count == 0) return;
        var chunks = ids.Chunk(WriteBatch).ToList();
        if (chunks.Count == 1)
        {
            await ProcessChunkAsync(c, chunks[0], baselineCompleted, total, ct).ConfigureAwait(false);
            return;
        }
        await Parallel.ForEachAsync(chunks, new ParallelOptions { MaxDegreeOfParallelism = WriteParallelism, CancellationToken = ct },
            (chunk, token) => new ValueTask(WithConnectionAsync(w => ProcessChunkAsync(w, chunk, baselineCompleted, total, token), token))).ConfigureAwait(false);
    }

    private async Task ProcessChunkAsync(DbConnection c, string[] chunk, bool baselineCompleted, Counter total, CancellationToken ct)
    {
        {
            try
            {
                await using var tx = await c.BeginTransactionAsync(ct).ConfigureAwait(false);
                var recorded = 0;
                foreach (var id in chunk)
                    if ((await SyncAsync(c, tx, id, baselineCompleted, ct).ConfigureAwait(false)).Recorded) recorded++;
                await tx.CommitAsync(ct).ConfigureAwait(false);
                Interlocked.Add(ref total.Recorded, recorded);
            }
            catch (Exception ex) when (ex is DbException or EventSourcingException or FormatException && chunk.Length > 1)
            {
                foreach (var id in chunk)
                    await ProcessOneAsync(c, id, baselineCompleted, total, ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is DbException or EventSourcingException or FormatException)
            {
                Interlocked.Add(ref total.Failed, chunk.Length);
                LogFailure(logger, ex, StreamType, chunk[0]);
            }
        }
    }

    private async Task ProcessOneAsync(DbConnection c, string id, bool baselineCompleted, Counter total, CancellationToken ct)
    {
        try
        {
            await using var tx = await c.BeginTransactionAsync(ct).ConfigureAwait(false);
            var (_, wrote) = await SyncAsync(c, tx, id, baselineCompleted, ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);
            if (wrote) Interlocked.Increment(ref total.Recorded);
        }
        catch (Exception ex) when (ex is DbException or EventSourcingException or FormatException)
        {
            Interlocked.Increment(ref total.Failed);
            LogFailure(logger, ex, StreamType, id);
        }
    }

    private async Task WithConnectionAsync(Func<DbConnection, Task> work, CancellationToken ct)
    {
        await using var c = connections.CreateConnection();
        await Db.OpenAsync(c, ct).ConfigureAwait(false);
        await work(c).ConfigureAwait(false);
    }

    private Task<(long? Version, bool Recorded)> SyncAsync(DbConnection c, DbTransaction tx, string id, bool baselineCompleted, CancellationToken ct) =>
        engine.SyncAsync(c, tx, id, baselineCompleted, source => Settings.External(time, source), ct);

    /// <summary>Normaliza pela chave (ex.: GUID gravado em maiúsculas vira o mesmo texto que a aplicação usa).</summary>
    private static string Normalize(string raw)
    {
        try { return JournalDefinition<TState, TKey>.KeyToText(JournalDefinition<TState, TKey>.KeyFromText(raw)); }
        catch (FormatException) { return raw; }
    }

    private sealed class Counter
    {
        public int Inspected, Recorded, Failed;
        public CaptureResult Result => new(Inspected, Recorded, Failed);
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Falha ao reconciliar {StreamType} {Id}; será tentado no próximo ciclo.")]
    private static partial void LogFailure(ILogger logger, Exception ex, string streamType, string id);
}
