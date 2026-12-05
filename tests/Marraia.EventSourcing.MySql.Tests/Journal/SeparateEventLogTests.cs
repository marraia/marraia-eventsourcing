using Marraia.EventSourcing.DependencyInjection;
using Marraia.EventSourcing.History;
using Marraia.EventSourcing.Journal;
using Marraia.EventSourcing.Relational;
using Marraia.EventSourcing.Relational.Connections;
using Marraia.EventSourcing.Relational.EventLog;
using Marraia.EventSourcing.Relational.Schema;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MySqlConnector;

namespace Marraia.EventSourcing.MySql.Tests.Journal;

/// <summary>O que só existe com o log em outro banco: outbox, entrega, banco do log fora do ar, entrega repetida.</summary>
[Collection(MySqlTestGroup.Name)]
public sealed class SeparateEventLogTests(MySqlContainerFixture mysql) : IAsyncLifetime
{
    private static readonly Guid Customer = Guid.Parse("33333333-3333-3333-3333-333333333333");
    private string _state = null!;
    private string _logDatabase = null!;
    private string _log = null!;
    private ServiceProvider? _services;

    public async Task InitializeAsync()
    {
        _state = mysql.ConnectionString(await mysql.CreateEmptyDatabaseAsync());
        _logDatabase = "log_" + Guid.NewGuid().ToString("N")[..10];   // ainda NÃO existe: cada teste decide quando criar
        _log = mysql.ConnectionString(_logDatabase);
        await ExecAsync(_state, """
            CREATE TABLE payments (
                payment_id  CHAR(36)      NOT NULL PRIMARY KEY,
                customer_id CHAR(36)      NOT NULL,
                amount      DECIMAL(18,2) NOT NULL,
                method      VARCHAR(20)   NOT NULL,
                description VARCHAR(250)  NULL,
                created_on  DATE          NOT NULL,
                cost_center VARCHAR(20)   NULL)
            """);
    }

    public async Task DisposeAsync()
    {
        if (_services is null) return;
        foreach (var hosted in _services.GetServices<IHostedService>()) await hosted.StopAsync(CancellationToken.None);
        await _services.DisposeAsync();
    }

    [Fact]
    public async Task Eventos_passam_pela_outbox_e_chegam_ao_outro_banco_sem_ficar_no_banco_do_estado()
    {
        await CreateLogDatabaseAsync();
        await StartAsync();

        var id = await RegisterAsync(10.50m);
        await AmendAsync(id, 20m, expectedVersion: 1);

        await WaitDeliveredAsync();
        // cada banco só com as tabelas do seu papel
        Assert.Equal("es_outbox,es_schema_history,es_settings,es_streams,payments", await TablesAsync(_state));
        Assert.Equal("es_events,es_schema_history", await TablesAsync(_log));
        Assert.Equal(2L, await ScalarAsync(_log, $"SELECT COUNT(*) FROM es_events WHERE stream_id = '{id}'"));
        Assert.Equal("10.50", await ScalarAsync(_log, $"SELECT JSON_UNQUOTE(JSON_EXTRACT(row_image, '$.amount')) FROM es_events WHERE stream_id = '{id}' AND version = 1"));

        var history = await HistoryAsync(id);
        Assert.Equal([1L, 2L], history.Events.Select(e => e.Version));
        Assert.All(history.Events, e => Assert.True(e.Position > 0));   // vieram do log, já entregues
        Assert.Contains(new FieldChange("amount", 10.50m, 20m), history.Entries[1].Changes);
    }

    [Fact]
    public async Task Quem_acabou_de_gravar_ja_ve_o_historico_mesmo_antes_da_entrega()
    {
        await CreateLogDatabaseAsync();
        await StartAsync(startDelivery: false);   // ninguém entregando: tudo fica na outbox

        var id = await RegisterAsync(10m);
        await AmendAsync(id, 11m, expectedVersion: 1);

        var history = await HistoryAsync(id);
        Assert.Equal([1L, 2L], history.Events.Select(e => e.Version));
        Assert.All(history.Events, e => Assert.Equal(0, e.Position));   // 0 = ainda na outbox
        Assert.Contains(new FieldChange("amount", 10m, 11m), history.Entries[1].Changes);
        Assert.Equal(2, (await StatusAsync()).Pending);

        await StartDeliveryAsync();
        await WaitDeliveredAsync();
        Assert.All((await HistoryAsync(id)).Events, e => Assert.True(e.Position > 0));
    }

    [Fact]
    public async Task Banco_do_log_fora_do_ar_nao_impede_gravar_nem_perde_eventos()
    {
        await StartAsync();   // o banco do log ainda não existe: toda entrega falha

        var id = await RegisterAsync(10m);
        await AmendAsync(id, 11m, expectedVersion: 1);
        await AmendAsync(id, 12m, expectedVersion: 2);

        var status = await WaitAsync(s => s.LastError is not null);
        Assert.True(status.SeparateDatabase);
        Assert.Equal(3, status.Pending);
        Assert.NotNull(status.OldestPendingAt);
        await Assert.ThrowsAnyAsync<Exception>(() => HistoryAsync(id));   // ler o histórico depende do banco do log

        await CreateLogDatabaseAsync();   // o banco do log volta
        await WaitDeliveredAsync();
        Assert.Equal([1L, 2L, 3L], await ScalarListAsync(_log, $"SELECT version FROM es_events WHERE stream_id = '{id}' ORDER BY position"));
        Assert.Equal(3, (await HistoryAsync(id)).Events.Count);
    }

    [Fact]
    public async Task Entregue_sai_da_outbox_na_hora_por_padrao()
    {
        await CreateLogDatabaseAsync();
        await StartAsync();
        var id = await RegisterAsync(10m);
        await AmendAsync(id, 11m, expectedVersion: 1);
        await WaitDeliveredAsync();

        Assert.Equal(0L, await ScalarAsync(_state, "SELECT COUNT(*) FROM es_outbox"));   // a outbox fica do tamanho da fila
        Assert.Equal(2L, await ScalarAsync(_log, $"SELECT COUNT(*) FROM es_events WHERE stream_id = '{id}'"));
    }

    [Fact]
    public async Task Com_RetainDelivered_o_entregue_fica_marcado_na_outbox()
    {
        await CreateLogDatabaseAsync();
        await StartAsync(retainDelivered: TimeSpan.FromHours(1));
        await RegisterAsync(10m);
        await WaitDeliveredAsync();

        Assert.Equal(1L, await ScalarAsync(_state, "SELECT COUNT(*) FROM es_outbox WHERE delivered_at IS NOT NULL"));
    }

    [Fact]
    public async Task Sobras_do_modo_marcado_sao_apagadas_ao_voltar_para_o_padrao()
    {
        await CreateLogDatabaseAsync();
        await StartAsync(retainDelivered: TimeSpan.FromHours(1));
        await RegisterAsync(10m);
        await WaitDeliveredAsync();
        await DisposeAsync();
        _services = null;

        await StartAsync();   // volta ao padrão (apagar na entrega)
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (Convert.ToInt64(await ScalarAsync(_state, "SELECT COUNT(*) FROM es_outbox"), System.Globalization.CultureInfo.InvariantCulture) > 0 && DateTime.UtcNow < deadline)
            await Task.Delay(100);
        Assert.Equal(0L, await ScalarAsync(_state, "SELECT COUNT(*) FROM es_outbox"));
    }

    [Fact]
    public async Task Entrega_repetida_no_meio_de_um_lote_nao_duplica_nem_perde_eventos()
    {
        await CreateLogDatabaseAsync();
        await StartAsync(startDelivery: false);
        var first = await RegisterAsync(10m);
        await ExecAsync(_state, "CREATE TABLE outbox_copy AS SELECT * FROM es_outbox");

        await StartDeliveryAsync();
        await WaitDeliveredAsync();

        // Simula: entregou no log, mas o banco do estado caiu antes de tirar da fila. O evento volta para a outbox,
        // junto com eventos novos: o lote multi-linha falha na duplicata e a entrega repete evento a evento.
        await ExecAsync(_state, """
            INSERT INTO es_outbox (destination, event_id, stream_type, stream_id, version, payload, created_at, available_at)
            SELECT destination, event_id, stream_type, stream_id, version, payload, created_at, available_at FROM outbox_copy
            """);
        var second = await RegisterAsync(20m);
        await WaitDeliveredAsync();

        Assert.Equal(1L, await ScalarAsync(_log, $"SELECT COUNT(*) FROM es_events WHERE stream_id = '{first}'"));
        Assert.Equal(1L, await ScalarAsync(_log, $"SELECT COUNT(*) FROM es_events WHERE stream_id = '{second}'"));
        Assert.Equal(0L, await ScalarAsync(_state, "SELECT COUNT(*) FROM es_outbox"));
    }

    [Fact]
    public async Task Muitos_eventos_sao_entregues_em_lotes_em_ordem()
    {
        await CreateLogDatabaseAsync();
        await StartAsync(startDelivery: false);
        var id = await RegisterAsync(1m);
        for (var v = 2; v <= 450; v++)   // mais de dois lotes de 200
            await AmendAsync(id, v, expectedVersion: v - 1);

        await StartDeliveryAsync();
        await WaitDeliveredAsync();

        Assert.Equal(Enumerable.Range(1, 450).Select(v => (long)v),
            await ScalarListAsync(_log, $"SELECT version FROM es_events WHERE stream_id = '{id}' ORDER BY position"));
        Assert.Equal(450, (await HistoryAsync(id)).Events.Count);
    }

    [Fact]
    public async Task Trocar_para_outro_banco_com_eventos_ainda_no_banco_do_estado_e_recusado_no_startup()
    {
        // Primeiro roda no modo mesmo banco e grava um evento.
        await StartAsync(separate: false);
        await RegisterAsync(1m);
        await DisposeAsync();
        _services = null;

        await CreateLogDatabaseAsync();
        var ex = await Assert.ThrowsAsync<EventSourcingUsageException>(() => StartAsync());
        Assert.Contains("es_events", ex.Message, StringComparison.Ordinal);
        // a parte que faltava (outbox) foi acrescentada e registrada, sem perder as que já existiam
        Assert.Equal("state,event-log,outbox", await ScalarAsync(_state, "SELECT parts FROM es_schema_history WHERE version = 1"));
    }

    // ---------------------------------------------------------------- apoio

    private async Task StartAsync(bool separate = true, bool startDelivery = true, TimeSpan? retainDelivered = null)
    {
        var services = new ServiceCollection().AddLogging();
        services.AddEventSourcing(es =>
        {
            es.UseMySql(_state)
              .AddEventTypesFromAssemblyContaining<PaymentRegistered>()
              .ConfigureRelational(o => o.SchemaMode = SchemaMode.Auto)
              .AddEventJournal<PaymentState, Guid>("payment", j => j
                  .Table("payments", t => t
                      .Key(x => x.PaymentId, "payment_id")
                      .Column(x => x.CustomerId, "customer_id")
                      .Column(x => x.Amount, "amount")
                      .Column(x => x.Method, "method")
                      .Column(x => x.Description, "description")
                      .Column(x => x.CreatedOn, "created_on"))
                  .PartitionBy(x => x.CustomerId));
            if (separate)
                es.UseSeparateMySqlEventLog(_log, o =>
                {
                    o.PollInterval = TimeSpan.FromMilliseconds(100);
                    o.MaxRetryDelay = TimeSpan.FromMilliseconds(300);
                    if (retainDelivered is { } retain) o.RetainDelivered = retain;
                });
        });
        _services = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        foreach (var hosted in _services.GetServices<IHostedService>().Where(h => startDelivery || !IsDelivery(h)))
            await hosted.StartAsync(CancellationToken.None);
    }

    private static bool IsDelivery(IHostedService h) => h.GetType().Name == "OutboxDeliveryWorker";

    private Task StartDeliveryAsync() => _services!.GetServices<IHostedService>().Single(IsDelivery).StartAsync(CancellationToken.None);

    private async Task<Guid> RegisterAsync(decimal amount)
    {
        var id = Guid.NewGuid();
        await InTransactionAsync(async (c, tx, journal) =>
        {
            await ExecAsync(c, tx, $"INSERT INTO payments (payment_id, customer_id, amount, method, created_on) VALUES ('{id}', '{Customer}', {Invariant(amount)}, 'Pix', '2026-11-05')");
            await journal.RecordAsync(id, new PaymentRegistered());
        });
        return id;
    }

    private Task AmendAsync(Guid id, decimal amount, long expectedVersion) =>
        InTransactionAsync(async (c, tx, journal) =>
        {
            await ExecAsync(c, tx, $"UPDATE payments SET amount = {Invariant(amount)} WHERE payment_id = '{id}'");
            await journal.RecordAsync(id, new PaymentAmended("ajuste"), expectedVersion);
        });

    private async Task InTransactionAsync(Func<MySqlConnection, MySqlTransaction, IEventJournal<PaymentState, Guid>, Task> work)
    {
        await using var scope = _services!.CreateAsyncScope();
        await using var c = new MySqlConnection(_state);
        await c.OpenAsync();
        await using var tx = await c.BeginTransactionAsync();
        scope.ServiceProvider.GetRequiredService<IEventStoreTransaction>().Enlist(tx);
        await work(c, tx, scope.ServiceProvider.GetRequiredService<IEventJournal<PaymentState, Guid>>());
        await tx.CommitAsync();
    }

    private async Task<EntityHistory<PaymentState>> HistoryAsync(Guid id)
    {
        await using var scope = _services!.CreateAsyncScope();
        return await scope.ServiceProvider.GetRequiredService<IEventHistory<PaymentState, Guid>>().GetAsync(id)
            ?? throw new InvalidOperationException("sem histórico");
    }

    private async Task<EventLogStatus> StatusAsync()
    {
        await using var scope = _services!.CreateAsyncScope();
        return await scope.ServiceProvider.GetRequiredService<IEventLogStatus>().GetAsync();
    }

    private async Task<EventLogStatus> WaitAsync(Func<EventLogStatus, bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (true)
        {
            var status = await StatusAsync();
            if (condition(status)) return status;
            if (DateTime.UtcNow > deadline) throw new TimeoutException($"Situação esperada não chegou: {status}");
            await Task.Delay(100);
        }
    }

    private Task<EventLogStatus> WaitDeliveredAsync() => WaitAsync(s => s.Pending == 0);

    private bool _logCreated;

    private async Task CreateLogDatabaseAsync()
    {
        if (_logCreated) return;
        await ExecAsync(mysql.ConnectionString("mysql"), $"CREATE DATABASE {_logDatabase}");
        _logCreated = true;
    }

    private static string Invariant(decimal value) => value.ToString(System.Globalization.CultureInfo.InvariantCulture);

    private static async Task ExecAsync(string connectionString, string sql)
    {
        await using var c = new MySqlConnection(connectionString);
        await c.OpenAsync();
        await using var cmd = new MySqlCommand(sql, c);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task ExecAsync(MySqlConnection c, MySqlTransaction tx, string sql)
    {
        await using var cmd = new MySqlCommand(sql, c, tx);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<string?> TablesAsync(string connectionString) => (string?)await ScalarAsync(connectionString,
        "SELECT GROUP_CONCAT(table_name ORDER BY table_name) FROM information_schema.tables WHERE table_schema = DATABASE()");

    private static async Task<object?> ScalarAsync(string connectionString, string sql)
    {
        await using var c = new MySqlConnection(connectionString);
        await c.OpenAsync();
        await using var cmd = new MySqlCommand(sql, c);
        return await cmd.ExecuteScalarAsync();
    }

    private static async Task<List<long>> ScalarListAsync(string connectionString, string sql)
    {
        await using var c = new MySqlConnection(connectionString);
        await c.OpenAsync();
        await using var cmd = new MySqlCommand(sql, c);
        await using var r = await cmd.ExecuteReaderAsync();
        var list = new List<long>();
        while (await r.ReadAsync()) list.Add(r.GetInt64(0));
        return list;
    }
}
