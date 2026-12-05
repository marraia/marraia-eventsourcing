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
    public async Task Entrega_repetida_nao_duplica_eventos()
    {
        await CreateLogDatabaseAsync();
        await StartAsync();
        var id = await RegisterAsync(10m);
        await WaitDeliveredAsync();

        // Simula: entregou no log, mas o banco do estado caiu antes de marcar como entregue.
        await ExecAsync(_state, "UPDATE es_outbox SET delivered_at = NULL");
        await WaitDeliveredAsync();

        Assert.Equal(1L, await ScalarAsync(_log, $"SELECT COUNT(*) FROM es_events WHERE stream_id = '{id}'"));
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

    private async Task StartAsync(bool separate = true, bool startDelivery = true)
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
