using System.Data.Common;
using Marraia.EventSourcing.Relational.Connections;
using Marraia.EventSourcing.Relational.Schema;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Marraia.EventSourcing.Relational.EventLog;

/// <summary>
/// Leva os eventos da <c>es_outbox</c> (banco do estado) para o log em outro banco, em ordem, com reenvio.
/// Só uma instância da aplicação entrega por vez (trava no banco do estado); as outras ficam de reserva.
/// </summary>
internal sealed partial class OutboxDeliveryWorker(
    IServiceScopeFactory scopes,
    EventLogPlacement placement,
    ISqlDialect sql,
    IEventStoreSchema schema,
    IOptions<EventLogOptions> options,
    IOptions<RelationalEventStoreOptions> relational,
    TimeProvider time,
    ILogger<OutboxDeliveryWorker> logger) : BackgroundService
{
    private const string LockName = "es_outbox:event-log";
    private bool _logSchemaReady;
    private int _failures;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!placement.IsSeparate) return;
        var o = options.Value;

        while (!stoppingToken.IsCancellationRequested)
        {
            var delay = o.PollInterval;
            try
            {
                await DeliverAsync(stoppingToken).ConfigureAwait(false);
                if (_failures > 0) LogRecovered(logger, _failures);
                _failures = 0;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _failures++;
                var backoff = TimeSpan.FromTicks(o.PollInterval.Ticks * (1L << Math.Min(_failures, 10)));
                delay = backoff < o.MaxRetryDelay ? backoff : o.MaxRetryDelay;
                LogFailure(logger, ex, _failures, delay.TotalSeconds);
            }

            try { await Task.Delay(delay, time, stoppingToken).ConfigureAwait(false); }
            catch (OperationCanceledException) { break; }
        }
    }

    /// <summary>Uma rodada: entrega tudo o que está pendente, em ordem, e limpa o que já foi entregue há tempo.</summary>
    internal async Task<int> DeliverAsync(CancellationToken ct)
    {
        await using var scope = scopes.CreateAsyncScope();
        var state = scope.ServiceProvider.GetRequiredService<IEventStoreConnections>();
        await using var c = state.CreateConnection();
        await Db.OpenAsync(c, ct).ConfigureAwait(false);

        if (!await sql.TryLockAsync(c, LockName, ct).ConfigureAwait(false)) return 0;   // outra instância está entregando
        try
        {
            var delivered = 0;
            var batchSize = options.Value.BatchSize;
            while (true)
            {
                var batch = await Db.ListAsync(c, null, $"""
                    SELECT id, payload FROM es_outbox WHERE destination = @d AND delivered_at IS NULL ORDER BY id {sql.Limit(batchSize)}
                    """, r => (Id: Db.Long(r, 0), Payload: Db.Text(r, 1)!), ct, ("@d", Outbox.Destination)).ConfigureAwait(false);
                if (batch.Count == 0) break;

                var current = batch[0].Id;
                try
                {
                    await EnsureLogSchemaAsync(scope.ServiceProvider, ct).ConfigureAwait(false);
                    var log = scope.ServiceProvider.GetRequiredService<IEventLog>();
                    await using var writer = await log.OpenWriterAsync(ct).ConfigureAwait(false);

                    foreach (var (id, payload) in batch)
                    {
                        current = id;
                        await writer.AppendAsync(RelationalEventLog.FromPayload(payload), ct).ConfigureAwait(false);
                        await Db.ExecuteAsync(c, null, "UPDATE es_outbox SET delivered_at = @at, attempts = attempts + 1, last_error = NULL WHERE id = @id", ct,
                            ("@at", Db.ToDb(time.GetUtcNow())), ("@id", id)).ConfigureAwait(false);
                        delivered++;
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    // Para no primeiro erro (os seguintes podem ser da mesma entidade e precisam entrar depois deste)
                    // e deixa o motivo no evento que está esperando, para o status e o monitoramento.
                    await Db.ExecuteAsync(c, null, "UPDATE es_outbox SET attempts = attempts + 1, last_error = @e WHERE id = @id", ct,
                        ("@e", Truncate(ex.Message, 1000)), ("@id", current)).ConfigureAwait(false);
                    throw;
                }
                if (batch.Count < batchSize) break;
            }

            await Db.ExecuteAsync(c, null, $"DELETE FROM es_outbox WHERE destination = @d AND delivered_at < @before {sql.Limit(1000)}", ct,
                ("@d", Outbox.Destination), ("@before", Db.ToDb(time.GetUtcNow() - options.Value.RetainDelivered))).ConfigureAwait(false);
            return delivered;
        }
        finally
        {
            await sql.UnlockAsync(c, LockName, CancellationToken.None).ConfigureAwait(false);
        }
    }

    /// <summary>No banco do log: cria (Auto) ou valida (Validate) o schema antes da primeira entrega.</summary>
    private async Task EnsureLogSchemaAsync(IServiceProvider services, CancellationToken ct)
    {
        if (_logSchemaReady) return;
        await PrepareLogSchemaAsync(placement, schema, relational.Value.SchemaMode, services, ct).ConfigureAwait(false);
        _logSchemaReady = true;
    }

    internal static async Task PrepareLogSchemaAsync(EventLogPlacement placement, IEventStoreSchema schema, SchemaMode mode,
        IServiceProvider services, CancellationToken ct)
    {
        await using var c = placement.CreateSeparateConnection(services);
        await Db.OpenAsync(c, ct).ConfigureAwait(false);
        switch (mode)
        {
            case SchemaMode.Auto:
                await schema.ApplyAsync(c, ct).ConfigureAwait(false);
                break;
            case SchemaMode.Validate:
                var applied = await schema.GetAppliedVersionAsync(c, ct).ConfigureAwait(false);
                if (applied < schema.LatestVersion)
                    throw new EventSourcingUsageException(
                        $"O schema do banco do log de eventos está na versão {applied}, mas a biblioteca precisa da {schema.LatestVersion}. " +
                        $"Aplique o script de GenerateScript(fromVersion: {applied}) também nesse banco. Os eventos continuam guardados na outbox.");
                break;
        }
    }

    private static string Truncate(string text, int max) => text.Length <= max ? text : text[..max];

    [LoggerMessage(Level = LogLevel.Warning, Message = "Entrega para o log de eventos falhou ({Failures}ª vez seguida); os eventos continuam na outbox. Nova tentativa em {Seconds}s.")]
    private static partial void LogFailure(ILogger logger, Exception ex, int failures, double seconds);

    [LoggerMessage(Level = LogLevel.Information, Message = "Entrega para o log de eventos voltou a funcionar depois de {Failures} falhas.")]
    private static partial void LogRecovered(ILogger logger, int failures);
}

/// <summary>Situação da outbox no banco do estado.</summary>
internal sealed class RelationalEventLogStatus(EventLogPlacement placement, IEventStoreConnections connections, ISqlDialect sql) : IEventLogStatus
{
    public async Task<EventLogStatus> GetAsync(CancellationToken cancellationToken = default)
    {
        if (!placement.IsSeparate) return new EventLogStatus(false, 0, null, null);

        await using DbConnection c = connections.CreateConnection();
        await Db.OpenAsync(c, cancellationToken).ConfigureAwait(false);
        var rows = await Db.ListAsync(c, null, """
            SELECT COUNT(*), MIN(created_at) FROM es_outbox WHERE destination = @d AND delivered_at IS NULL
            """, r => (Count: Db.Long(r, 0), Oldest: r.IsDBNull(1) ? (DateTimeOffset?)null : Db.Utc(r, 1)), cancellationToken,
            ("@d", Outbox.Destination)).ConfigureAwait(false);
        var error = await Db.ScalarAsync(c, null,
            $"SELECT last_error FROM es_outbox WHERE destination = @d AND delivered_at IS NULL ORDER BY id {sql.Limit(1)}", cancellationToken, ("@d", Outbox.Destination)).ConfigureAwait(false);
        return new EventLogStatus(true, rows[0].Count, rows[0].Oldest, error as string);
    }
}
