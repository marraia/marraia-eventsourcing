using System.Data.Common;
using Marraia.EventSourcing.Relational.Connections;
using Marraia.EventSourcing.Relational.EventLog;
using Marraia.EventSourcing.Relational.Journal;
using Marraia.EventSourcing.Relational.Schema;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Marraia.EventSourcing.Relational.Hosting;

/// <summary>
/// Antes da aplicação atender: espera o banco, aplica (Auto) ou valida (Validate) o schema <c>es_*</c>, valida cada
/// tabela mapeada e faz a carga inicial quando configurada. Qualquer problema impede o startup.
/// </summary>
internal sealed partial class EventStoreStartup(
    IServiceScopeFactory scopes,
    IEventStoreSchema schema,
    ISqlDialect dialect,
    TableInfoCache tables,
    IEnumerable<IJournalRegistration> journals,
    EventLogPlacement placement,
    IOptions<RelationalEventStoreOptions> options,
    TimeProvider time,
    ILogger<EventStoreStartup> logger) : IHostedService
{
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        await using var scope = scopes.CreateAsyncScope();
        var connections = scope.ServiceProvider.GetRequiredService<IEventStoreConnections>();
        await using var connection = await ConnectAsync(connections, cancellationToken).ConfigureAwait(false);

        // Cada banco recebe só as tabelas do seu papel: com os eventos em outro banco, o da tabela não tem es_events.
        var parts = placement.IsSeparate ? SchemaParts.StateDatabase : SchemaParts.SameDatabase;
        await PrepareSchemaAsync(schema, options.Value.SchemaMode, connection, parts, "do event store (banco da sua tabela)", cancellationToken)
            .ConfigureAwait(false);

        if (placement.IsSeparate)
        {
            await EnsureNoLocalEventsAsync(connection, cancellationToken).ConfigureAwait(false);
            // O banco do log não segura o startup: se estiver fora, a aplicação sobe e a outbox guarda os eventos.
            try
            {
                await OutboxDeliveryWorker.PrepareLogSchemaAsync(placement, schema, options.Value.SchemaMode, scope.ServiceProvider, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is DbException or EventSourcingUsageException)
            {
                LogLogUnavailable(logger, ex.Message);
            }
        }

        foreach (var journal in journals)
        {
            await journal.ValidateTableAsync(dialect, tables, connection, cancellationToken).ConfigureAwait(false);
            if (journal.ImportBaselineOnStartup)
            {
                var result = await journal.Capture(scope.ServiceProvider).ImportBaselineAsync(cancellationToken).ConfigureAwait(false);
                if (result.Recorded > 0 || result.Failed > 0)
                    LogBaseline(logger, journal.StreamType, result.Recorded, result.Failed);
            }
        }
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    /// <summary>Auto: aplica o que falta. Validate: falha se faltar versão ou parte, dizendo qual script gerar.</summary>
    internal static async Task PrepareSchemaAsync(IEventStoreSchema schema, SchemaMode mode, DbConnection connection, SchemaParts parts,
        string what, CancellationToken ct)
    {
        switch (mode)
        {
            case SchemaMode.Auto:
                await schema.ApplyAsync(connection, parts, ct).ConfigureAwait(false);
                break;
            case SchemaMode.Validate:
                var state = await schema.GetStateAsync(connection, ct).ConfigureAwait(false);
                if (!state.Satisfies(schema.LatestVersion, parts))
                    throw new EventSourcingUsageException(
                        $"O schema {what} está na versão {state.Version} com as partes [{state.Parts}], mas a biblioteca precisa da versão " +
                        $"{schema.LatestVersion} com [{parts}]. Gere o script com GenerateScript(fromVersion: {state.Version}, parts: SchemaParts.{parts}, " +
                        $"appliedParts: {state.Parts}) e aplique por GMUD (ou use SchemaMode.Auto em desenvolvimento).");
                break;
        }
    }

    /// <summary>
    /// Log em outro banco, mas com eventos ainda no banco do estado: o histórico antigo ficaria invisível.
    /// Para trocar de modo, copie es_events para o novo banco antes (e esvazie a tabela antiga).
    /// </summary>
    private static async Task EnsureNoLocalEventsAsync(DbConnection connection, CancellationToken ct)
    {
        object? count;
        try
        {
            count = await Db.ScalarAsync(connection, null, "SELECT COUNT(*) FROM es_events", ct).ConfigureAwait(false);
        }
        catch (DbException)
        {
            return;   // sem es_events no banco do estado (SchemaMode.None): nada a conferir
        }
        if (Convert.ToInt64(count, System.Globalization.CultureInfo.InvariantCulture) > 0)
            throw new EventSourcingUsageException(
                $"O log de eventos foi configurado em outro banco (UseSeparate…EventLog), mas o banco do estado ainda tem {count} eventos em es_events. " +
                "Copie esses eventos para o banco do log e esvazie es_events no banco do estado antes de trocar de modo; senão o histórico antigo some das consultas.");
    }

    private async Task<DbConnection> ConnectAsync(IEventStoreConnections connections, CancellationToken ct)
    {
        var deadline = time.GetUtcNow() + options.Value.StartupConnectTimeout;
        while (true)
        {
            var connection = connections.CreateConnection();
            try
            {
                await Db.OpenAsync(connection, ct).ConfigureAwait(false);
                return connection;
            }
            catch (DbException ex) when (time.GetUtcNow() < deadline)
            {
                await connection.DisposeAsync().ConfigureAwait(false);
                LogWaiting(logger, ex.Message);
                await Task.Delay(TimeSpan.FromSeconds(2), time, ct).ConfigureAwait(false);
            }
        }
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Aguardando o banco do event store: {Reason}")]
    private static partial void LogWaiting(ILogger logger, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Banco do log de eventos indisponível no startup ({Reason}). A aplicação sobe; os eventos ficam na outbox até ele voltar.")]
    private static partial void LogLogUnavailable(ILogger logger, string reason);

    [LoggerMessage(Level = LogLevel.Information, Message = "Carga inicial de {StreamType}: {Recorded} registros importados, {Failed} falhas.")]
    private static partial void LogBaseline(ILogger logger, string streamType, int recorded, int failed);
}

/// <summary>
/// Roda a reconciliação de cada entidade com <c>DetectExternalChanges</c> no intervalo configurado. As tabelas que
/// vencem no mesmo ciclo rodam em paralelo (cada uma na sua conexão): uma tabela grande não atrasa as outras.
/// </summary>
internal sealed partial class ExternalChangeWorker(
    IServiceScopeFactory scopes,
    IEnumerable<IJournalRegistration> journals,
    TimeProvider time,
    ILogger<ExternalChangeWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var active = journals.Where(j => j.ReconcileEvery is not null).ToList();
        if (active.Count == 0) return;

        var next = active.ToDictionary(j => j.StreamType, _ => time.GetUtcNow());
        var tick = active.Min(j => j.ReconcileEvery!.Value);
        using var timer = new PeriodicTimer(tick < TimeSpan.FromSeconds(1) ? TimeSpan.FromSeconds(1) : tick, time);

        do
        {
            var due = active.Where(j => time.GetUtcNow() >= next[j.StreamType]).ToList();
            await Task.WhenAll(due.Select(journal => ReconcileAsync(journal, stoppingToken))).ConfigureAwait(false);
            // O próximo ciclo conta a partir do fim da passada: uma passada longa não emenda na seguinte.
            foreach (var journal in due)
                next[journal.StreamType] = time.GetUtcNow() + journal.ReconcileEvery!.Value;
        }
        while (await timer.WaitForNextTickAsync(stoppingToken).ConfigureAwait(false));
    }

    private async Task ReconcileAsync(IJournalRegistration journal, CancellationToken ct)
    {
        try
        {
            await using var scope = scopes.CreateAsyncScope();
            var result = await journal.Capture(scope.ServiceProvider).ReconcileAsync(ct).ConfigureAwait(false);
            if (result.Recorded > 0 || result.Failed > 0)
                LogResult(logger, journal.StreamType, result.Recorded, result.Failed);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            LogError(logger, ex, journal.StreamType);
        }
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Reconciliação de {StreamType}: {Recorded} mudanças externas registradas, {Failed} falhas.")]
    private static partial void LogResult(ILogger logger, string streamType, int recorded, int failed);

    [LoggerMessage(Level = LogLevel.Error, Message = "Reconciliação de {StreamType} falhou; tenta de novo no próximo ciclo.")]
    private static partial void LogError(ILogger logger, Exception ex, string streamType);
}
