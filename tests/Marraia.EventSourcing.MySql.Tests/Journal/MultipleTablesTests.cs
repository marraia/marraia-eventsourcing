using Marraia.EventSourcing.DependencyInjection;
using Marraia.EventSourcing.Events;
using Marraia.EventSourcing.History;
using Marraia.EventSourcing.Journal;
using Marraia.EventSourcing.Metadata;
using Marraia.EventSourcing.Relational;
using Marraia.EventSourcing.Relational.Connections;
using Marraia.EventSourcing.Relational.EventLog;
using Marraia.EventSourcing.Relational.Schema;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MySqlConnector;

namespace Marraia.EventSourcing.MySql.Tests.Journal;

public sealed record InvoiceState(long InvoiceId, Guid CustomerId, decimal Total, string Status);

[EventType("test-invoice-issued", Kind = ChangeKind.Created)]
public sealed record InvoiceIssued : IDomainEvent;

[EventType("test-invoice-cancelled", Kind = ChangeKind.Amended)]
public sealed record InvoiceCancelled(string? Reason) : IDomainEvent, IHasReason;

[EventType("test-invoice-deleted", Kind = ChangeKind.Deleted)]
public sealed record InvoiceDeleted(string? Reason) : IDomainEvent, IHasReason;

[EventType("test-invoice-restored", Kind = ChangeKind.Restored)]
public sealed record InvoiceRestored(string? Reason) : IDomainEvent, IHasReason;

/// <summary>
/// Várias tabelas no mesmo event store: <c>payments</c> (GUID) e <c>invoices</c> (BIGINT AUTO_INCREMENT), cada uma
/// com o seu journal. Roda com os eventos no mesmo banco e em outro banco.
/// </summary>
public abstract class MultipleTablesScenarios(MySqlContainerFixture mysql) : IAsyncLifetime
{
    private static readonly Guid Customer = Guid.Parse("44444444-4444-4444-4444-444444444444");
    private string _state = null!;
    private ServiceProvider _services = null!;

    protected MySqlContainerFixture MySql { get; } = mysql;
    protected string? LogConnectionString { get; set; }

    protected virtual Task BeforeConfigureAsync() => Task.CompletedTask;

    public async Task InitializeAsync()
    {
        _state = MySql.ConnectionString(await MySql.CreateEmptyDatabaseAsync());
        await BeforeConfigureAsync();
        await ExecAsync("""
            CREATE TABLE payments (
                payment_id  CHAR(36)      NOT NULL PRIMARY KEY,
                customer_id CHAR(36)      NOT NULL,
                amount      DECIMAL(18,2) NOT NULL,
                method      VARCHAR(20)   NOT NULL,
                description VARCHAR(250)  NULL,
                created_on  DATE          NOT NULL)
            """);
        await ExecAsync("""
            CREATE TABLE invoices (
                invoice_id  BIGINT        NOT NULL AUTO_INCREMENT PRIMARY KEY,
                customer_id CHAR(36)      NOT NULL,
                total       DECIMAL(18,2) NOT NULL,
                status      VARCHAR(20)   NOT NULL,
                notes       VARCHAR(100)  NULL)
            """);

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
                  .PartitionBy(x => x.CustomerId))
              .AddEventJournal<InvoiceState, long>("invoice", j => j
                  .Table("invoices", t => t
                      .Key(x => x.InvoiceId, "invoice_id")
                      .Column(x => x.CustomerId, "customer_id")
                      .Column(x => x.Total, "total")
                      .Column(x => x.Status, "status"))
                  .PartitionBy(x => x.CustomerId));
            if (LogConnectionString is not null)
                es.UseSeparateMySqlEventLog(LogConnectionString, o => o.PollInterval = TimeSpan.FromMilliseconds(100));
        });
        _services = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        foreach (var hosted in _services.GetServices<IHostedService>())
            await hosted.StartAsync(CancellationToken.None);
    }

    public async Task DisposeAsync()
    {
        foreach (var hosted in _services.GetServices<IHostedService>())
            await hosted.StopAsync(CancellationToken.None);
        await _services.DisposeAsync();
    }

    [Fact]
    public async Task Duas_tabelas_na_mesma_transacao_cada_uma_com_o_seu_historico()
    {
        var paymentId = Guid.NewGuid();
        long invoiceId = 0;

        using (EventContextScope.Begin("maria"))
        {
            await InTransactionAsync(async (c, tx, scope) =>
            {
                await ExecAsync(c, tx, $"INSERT INTO payments VALUES ('{paymentId}', '{Customer}', 100.00, 'Pix', NULL, '2026-11-05')");
                await ExecAsync(c, tx, $"INSERT INTO invoices (customer_id, total, status) VALUES ('{Customer}', 100.00, 'open')");
                invoiceId = Convert.ToInt64(await ScalarAsync(c, tx, "SELECT LAST_INSERT_ID()"), System.Globalization.CultureInfo.InvariantCulture);

                await Journal<PaymentState, Guid>(scope).RecordAsync(paymentId, new PaymentRegistered());
                await Journal<InvoiceState, long>(scope).RecordAsync(invoiceId, new InvoiceIssued());
            });
        }
        using (EventContextScope.Begin("joao"))
        {
            await InTransactionAsync(async (c, tx, scope) =>
            {
                await ExecAsync(c, tx, $"UPDATE invoices SET status = 'cancelled' WHERE invoice_id = {invoiceId}");
                await Journal<InvoiceState, long>(scope).RecordAsync(invoiceId, new InvoiceCancelled("emitida em duplicidade"), expectedVersion: 1);
            });
        }

        var payment = await HistoryAsync<PaymentState, Guid>(paymentId);
        Assert.Equal("payment", payment.StreamType);
        Assert.Single(payment.Entries);

        var invoice = await HistoryAsync<InvoiceState, long>(invoiceId);
        Assert.Equal("invoice", invoice.StreamType);
        Assert.Equal(invoiceId.ToString(System.Globalization.CultureInfo.InvariantCulture), invoice.StreamId);
        Assert.Equal(["maria", "joao"], invoice.Entries.Select(e => e.PerformedBy));
        Assert.Equal("emitida em duplicidade", invoice.Entries[1].Reason);
        Assert.Contains(new FieldChange("status", "open", "cancelled"), invoice.Entries[1].Changes);
        Assert.Equal(invoiceId, invoice.Current.State!.InvoiceId);

        // a auditoria do cliente é por tabela: cada histórico vê só a sua entidade
        await using var scope = _services.CreateAsyncScope();
        Assert.Single(await scope.ServiceProvider.GetRequiredService<IEventHistory<PaymentState, Guid>>().GetByPartitionAsync(Customer.ToString()));
        Assert.Single(await scope.ServiceProvider.GetRequiredService<IEventHistory<InvoiceState, long>>().GetByPartitionAsync(Customer.ToString()));
    }

    [Fact]
    public async Task Chave_auto_increment_excluida_e_restaurada_volta_com_o_mesmo_id()
    {
        long invoiceId = 0;
        await InTransactionAsync(async (c, tx, scope) =>
        {
            await ExecAsync(c, tx, $"INSERT INTO invoices (customer_id, total, status, notes) VALUES ('{Customer}', 50.00, 'open', 'nota não mapeada')");
            invoiceId = Convert.ToInt64(await ScalarAsync(c, tx, "SELECT LAST_INSERT_ID()"), System.Globalization.CultureInfo.InvariantCulture);
            await Journal<InvoiceState, long>(scope).RecordAsync(invoiceId, new InvoiceIssued());
        });
        await InTransactionAsync(async (c, tx, scope) =>
        {
            await Journal<InvoiceState, long>(scope).RecordAsync(invoiceId, new InvoiceDeleted("teste"));
            await ExecAsync(c, tx, $"DELETE FROM invoices WHERE invoice_id = {invoiceId}");
        });

        await InTransactionAsync((_, _, scope) => Journal<InvoiceState, long>(scope).RestoreRowAsync(invoiceId, new InvoiceRestored("engano")));

        Assert.Equal("nota não mapeada", await ScalarAsync($"SELECT notes FROM invoices WHERE invoice_id = {invoiceId}"));
        Assert.Equal(3, (await HistoryAsync<InvoiceState, long>(invoiceId)).Current.Version);

        // o contador AUTO_INCREMENT segue em frente: a próxima fatura não reaproveita o id restaurado
        await ExecAsync($"INSERT INTO invoices (customer_id, total, status) VALUES ('{Customer}', 1.00, 'open')");
        Assert.True(Convert.ToInt64(await ScalarAsync("SELECT MAX(invoice_id) FROM invoices"), System.Globalization.CultureInfo.InvariantCulture) > invoiceId);
    }

    [Fact]
    public async Task Reconciliacao_de_uma_tabela_nao_mexe_na_outra()
    {
        await ExecAsync($"INSERT INTO invoices (customer_id, total, status) VALUES ('{Customer}', 10.00, 'open')");
        await ExecAsync($"INSERT INTO payments VALUES ('{Guid.NewGuid()}', '{Customer}', 5.00, 'Pix', NULL, '2026-11-05')");

        await using var scope = _services.CreateAsyncScope();
        var captures = scope.ServiceProvider.GetServices<IExternalChangeCapture>().ToDictionary(c => c.StreamType);
        Assert.Equal(["invoice", "payment"], captures.Keys.Order());

        Assert.Equal(1, (await captures["invoice"].ImportBaselineAsync()).Recorded);
        Assert.Equal(1L, await ScalarAsync("SELECT COUNT(*) FROM es_streams WHERE stream_type = 'invoice'"));
        Assert.Equal(0L, await ScalarAsync("SELECT COUNT(*) FROM es_streams WHERE stream_type = 'payment'"));

        await ExecAsync("UPDATE invoices SET total = 12.00");
        Assert.Equal(1, (await captures["invoice"].ReconcileAsync()).Recorded);
    }

    // ---------------------------------------------------------------- apoio

    private static IEventJournal<TState, TKey> Journal<TState, TKey>(IServiceProvider scope) where TKey : notnull =>
        scope.GetRequiredService<IEventJournal<TState, TKey>>();

    private async Task<EntityHistory<TState>> HistoryAsync<TState, TKey>(TKey id) where TKey : notnull
    {
        await using var scope = _services.CreateAsyncScope();
        var history = scope.ServiceProvider.GetRequiredService<IEventHistory<TState, TKey>>();
        // com os eventos em outro banco, a leitura junta log + outbox: não precisa esperar a entrega
        return await history.GetAsync(id) ?? throw new InvalidOperationException($"sem histórico para {id}");
    }

    private async Task InTransactionAsync(Func<MySqlConnection, MySqlTransaction, IServiceProvider, Task> work)
    {
        await using var scope = _services.CreateAsyncScope();
        await using var c = new MySqlConnection(_state);
        await c.OpenAsync();
        await using var tx = await c.BeginTransactionAsync();
        scope.ServiceProvider.GetRequiredService<IEventStoreTransaction>().Enlist(tx);
        await work(c, tx, scope.ServiceProvider);
        await tx.CommitAsync();
    }

    private static async Task ExecAsync(MySqlConnection c, MySqlTransaction tx, string sql)
    {
        await using var cmd = new MySqlCommand(sql, c, tx);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<object?> ScalarAsync(MySqlConnection c, MySqlTransaction tx, string sql)
    {
        await using var cmd = new MySqlCommand(sql, c, tx);
        return await cmd.ExecuteScalarAsync();
    }

    private async Task ExecAsync(string sql)
    {
        await using var c = new MySqlConnection(_state);
        await c.OpenAsync();
        await using var cmd = new MySqlCommand(sql, c);
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task<object?> ScalarAsync(string sql)
    {
        await using var c = new MySqlConnection(_state);
        await c.OpenAsync();
        await using var cmd = new MySqlCommand(sql, c);
        return await cmd.ExecuteScalarAsync();
    }
}

[Collection(MySqlTestGroup.Name)]
public sealed class MultipleTablesSameDatabaseTests(MySqlContainerFixture mysql) : MultipleTablesScenarios(mysql);

[Collection(MySqlTestGroup.Name)]
public sealed class MultipleTablesSeparateEventLogTests(MySqlContainerFixture mysql) : MultipleTablesScenarios(mysql)
{
    protected override async Task BeforeConfigureAsync() =>
        LogConnectionString = MySql.ConnectionString(await MySql.CreateEmptyDatabaseAsync());
}

/// <summary>Configurações que não podem se repetir entre journals.</summary>
public sealed class JournalRegistrationTests
{
    [Fact]
    public void Nome_tabela_ou_estado_repetido_e_recusado_na_configuracao()
    {
        static void Register(EventSourcingBuilder es, string name, string table) =>
            es.AddEventJournal<InvoiceState, long>(name, j => j.Table(table, t => t.Key(x => x.InvoiceId, "invoice_id").Column(x => x.Total, "total")));

        Assert.Contains("nome 'invoice'", Configure(es =>
        {
            Register(es, "invoice", "invoices");
            es.AddEventJournal<PaymentState, Guid>("invoice", j => j.Table("payments", t => t.Key(x => x.PaymentId, "payment_id").Column(x => x.Amount, "amount")));
        }), StringComparison.Ordinal);

        Assert.Contains("já está mapeada no journal 'invoice'", Configure(es =>
        {
            Register(es, "invoice", "invoices");
            es.AddEventJournal<PaymentState, Guid>("payment", j => j.Table("INVOICES", t => t.Key(x => x.PaymentId, "payment_id").Column(x => x.Amount, "amount")));
        }), StringComparison.Ordinal);

        Assert.Contains("InvoiceState", Configure(es =>
        {
            Register(es, "invoice", "invoices");
            Register(es, "invoice-archive", "invoices_archive");
        }), StringComparison.Ordinal);
    }

    private static string Configure(Action<EventSourcingBuilder> configure) =>
        Assert.Throws<EventSourcingUsageException>(() => new ServiceCollection().AddEventSourcing(es => configure(es.UseMySql("Server=x")))).Message;
}
