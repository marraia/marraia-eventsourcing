using Marraia.EventSourcing.DependencyInjection;
using Marraia.EventSourcing.Journal;
using Marraia.EventSourcing.Relational;
using Marraia.EventSourcing.Relational.Schema;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MySqlConnector;

namespace Marraia.EventSourcing.MySql.Tests.Journal;

/// <summary>
/// Reconciliação com mais linhas do que cabem numa leitura: a passada completa termina na mesma chamada,
/// e só uma instância reconcilia cada tabela por vez.
/// </summary>
[Collection(MySqlTestGroup.Name)]
public sealed class ReconciliationTests(MySqlContainerFixture mysql) : IAsyncLifetime
{
    private static readonly Guid Customer = Guid.Parse("55555555-5555-5555-5555-555555555555");
    private string _cs = null!;
    private ServiceProvider _services = null!;

    public async Task InitializeAsync()
    {
        _cs = mysql.ConnectionString(await mysql.CreateEmptyDatabaseAsync());
        await ExecAsync("""
            CREATE TABLE payments (
                payment_id  CHAR(36)      NOT NULL PRIMARY KEY,
                customer_id CHAR(36)      NOT NULL,
                amount      DECIMAL(18,2) NOT NULL,
                method      VARCHAR(20)   NOT NULL,
                description VARCHAR(250)  NULL,
                created_on  DATE          NOT NULL)
            """);
        for (var i = 1; i <= 10; i++)
            await ExecAsync($"INSERT INTO payments VALUES ('{Id(i)}', '{Customer}', {i}.00, 'Pix', NULL, '2026-11-05')");

        var services = new ServiceCollection().AddLogging();
        services.AddEventSourcing(es => es
            .UseMySql(_cs)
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
                .PartitionBy(x => x.CustomerId)
                .DetectExternalChanges(TimeSpan.FromHours(1), batchSize: 3)));   // 3 linhas por leitura: força várias leituras
        _services = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        // Só o startup (schema e validação): o teste chama a reconciliação, sem o worker disputando a trava.
        foreach (var hosted in _services.GetServices<IHostedService>().Where(h => h.GetType().Name != "ExternalChangeWorker"))
            await hosted.StartAsync(CancellationToken.None);
    }

    public async Task DisposeAsync() => await _services.DisposeAsync();

    [Fact]
    public async Task Passada_completa_registra_todas_as_mudancas_numa_unica_chamada()
    {
        var import = await CaptureAsync(c => c.ImportBaselineAsync());
        Assert.Equal(10, import.Recorded);   // 10 linhas, lidas de 3 em 3

        for (var i = 1; i <= 4; i++) await ExecAsync($"UPDATE payments SET amount = amount + 100 WHERE payment_id = '{Id(i)}'");
        for (var i = 5; i <= 7; i++) await ExecAsync($"DELETE FROM payments WHERE payment_id = '{Id(i)}'");
        for (var i = 11; i <= 12; i++) await ExecAsync($"INSERT INTO payments VALUES ('{Id(i)}', '{Customer}', 1.00, 'Pix', NULL, '2026-11-05')");

        var result = await CaptureAsync(c => c.ReconcileAsync());
        Assert.Equal(4 + 3 + 2, result.Recorded);   // tudo na mesma chamada, mesmo com leituras de 3 linhas
        Assert.Equal(0, result.Failed);
        Assert.Equal(0, (await CaptureAsync(c => c.ReconcileAsync())).Recorded);

        Assert.Equal(3L, await ScalarAsync("SELECT COUNT(*) FROM es_streams WHERE status = 'deleted'"));
        Assert.Equal(4L, await ScalarAsync("SELECT COUNT(*) FROM es_events WHERE event_type = 'es-row-changed-externally'"));
        Assert.Equal(2L, await ScalarAsync("SELECT COUNT(*) FROM es_events WHERE event_type = 'es-row-registered-externally'"));
    }

    [Fact]
    public async Task So_uma_instancia_reconcilia_a_tabela_por_vez()
    {
        await CaptureAsync(c => c.ImportBaselineAsync());
        await ExecAsync($"UPDATE payments SET amount = 77.00 WHERE payment_id = '{Id(1)}'");

        // Outra instância está com a trava da tabela: esta pula o ciclo, sem registrar nada.
        await using (var other = new MySqlConnection(_cs))
        {
            await other.OpenAsync();
            await using (var get = new MySqlCommand("SELECT GET_LOCK(LEFT(CONCAT(DATABASE(), ':', 'es_reconcile:payment'), 64), 0)", other))
                Assert.Equal(1L, Convert.ToInt64(await get.ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture));
            Assert.Equal(new CaptureResult(0, 0, 0), await CaptureAsync(c => c.ReconcileAsync()));
        }   // fechar a conexão libera a trava

        Assert.Equal(1, (await CaptureAsync(c => c.ReconcileAsync())).Recorded);
    }

    // ---------------------------------------------------------------- apoio

    private static Guid Id(int i) => Guid.Parse($"00000000-0000-4000-8000-{i:D12}");

    private async Task<CaptureResult> CaptureAsync(Func<IExternalChangeCapture, Task<CaptureResult>> run)
    {
        await using var scope = _services.CreateAsyncScope();
        return await run(scope.ServiceProvider.GetServices<IExternalChangeCapture>().Single());
    }

    private async Task ExecAsync(string sql)
    {
        await using var c = new MySqlConnection(_cs);
        await c.OpenAsync();
        await using var cmd = new MySqlCommand(sql, c);
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task<object?> ScalarAsync(string sql)
    {
        await using var c = new MySqlConnection(_cs);
        await c.OpenAsync();
        await using var cmd = new MySqlCommand(sql, c);
        return await cmd.ExecuteScalarAsync();
    }
}
