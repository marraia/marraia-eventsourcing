using System.Data.Common;
using Marraia.EventSourcing.DependencyInjection;
using Marraia.EventSourcing.Events;
using Marraia.EventSourcing.Events.Builtin;
using Marraia.EventSourcing.History;
using Marraia.EventSourcing.Journal;
using Marraia.EventSourcing.MarraiaMySql;
using Marraia.EventSourcing.Metadata;
using Marraia.EventSourcing.Relational;
using Marraia.EventSourcing.Relational.Connections;
using Marraia.EventSourcing.Relational.Journal;
using Marraia.EventSourcing.Relational.Schema;
using Marraia.MySql.Configurations;
using Marraia.MySql.UoW.Interfaces;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MySqlConnector;

namespace Marraia.EventSourcing.MySql.Tests.Journal;

public enum Method { Pix, CreditCard }

public sealed record PaymentState(Guid PaymentId, Guid CustomerId, decimal Amount, Method Method, string? Description, DateOnly CreatedOn);

[EventType("test-payment-registered", Kind = ChangeKind.Created)]
public sealed record PaymentRegistered : IDomainEvent;

[EventType("test-payment-amended", Kind = ChangeKind.Amended)]
public sealed record PaymentAmended(string? Reason) : IDomainEvent, IHasReason;

[EventType("test-payment-deleted", Kind = ChangeKind.Deleted)]
public sealed record PaymentDeleted(string? Reason) : IDomainEvent, IHasReason;

[EventType("test-payment-restored", Kind = ChangeKind.Restored)]
public sealed record PaymentRestored(string? Reason) : IDomainEvent, IHasReason;

/// <summary>A transação da "aplicação": o que o sistema usa hoje para gravar a tabela.</summary>
public interface IAppTransaction : IAsyncDisposable
{
    DbConnection Connection { get; }
    DbTransaction Transaction { get; }
    Task CommitAsync();
}

/// <summary>
/// Cenários do modo Histórico de eventos (estilo B: a aplicação grava a tabela e chama RecordAsync).
/// Rodam com MySqlConnector e com Marraia.MySql/MySql.Data: o comportamento precisa ser o mesmo.
/// </summary>
public abstract class JournalScenarios(MySqlContainerFixture mysql) : IAsyncLifetime
{
    private static readonly Guid Customer = Guid.Parse("22222222-2222-2222-2222-222222222222");

    protected ServiceProvider Services { get; private set; } = null!;
    protected string ConnectionString { get; private set; } = null!;

    protected MySqlContainerFixture MySql { get; } = mysql;

    protected abstract void ConfigureProvider(IServiceCollection services, EventSourcingBuilder es, string connectionString);

    /// <summary>Preparação assíncrona antes de configurar (ex.: criar o banco do log em outro banco).</summary>
    protected virtual Task BeforeConfigureAsync() => Task.CompletedTask;
    protected abstract Task<IAppTransaction> BeginAsync(IServiceProvider scope);

    public async Task InitializeAsync()
    {
        ConnectionString = MySql.ConnectionString(await MySql.CreateEmptyDatabaseAsync());
        await BeforeConfigureAsync();
        await ExecAsync("""
            CREATE TABLE payments (
                payment_id  CHAR(36)      NOT NULL PRIMARY KEY,
                customer_id CHAR(36)      NOT NULL,
                amount      DECIMAL(18,2) NOT NULL,
                method      VARCHAR(20)   NOT NULL,
                description VARCHAR(250)  NULL,
                created_on  DATE          NOT NULL,
                cost_center VARCHAR(20)   NULL          -- coluna NÃO mapeada: precisa sobreviver à restauração
            )
            """);

        var services = new ServiceCollection().AddLogging();
        services.AddEventSourcing(es =>
        {
            ConfigureProvider(services, es, ConnectionString);
            es.AddEventTypesFromAssemblyContaining<PaymentRegistered>()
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
        });
        Services = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        // Startup (schema, validação) e os workers: com o log em outro banco, a entrega roda durante os testes.
        foreach (var hosted in Services.GetServices<IHostedService>())
            await hosted.StartAsync(CancellationToken.None);
    }

    public async Task DisposeAsync()
    {
        foreach (var hosted in Services.GetServices<IHostedService>())
            await hosted.StopAsync(CancellationToken.None);
        await Services.DisposeAsync();
    }

    [Fact]
    public async Task Inclusao_e_alteracao_geram_historico_com_diff_motivo_e_decimal_exato()
    {
        var id = Guid.NewGuid();
        using (EventContextScope.Begin("maria"))
        {
            Assert.Equal(1, await InTransactionAsync(async (app, journal) =>
            {
                await Insert(app, id, 10.50m);
                return await journal.RecordAsync(id, new PaymentRegistered());
            }));
        }
        using (EventContextScope.Begin("joao"))
        {
            Assert.Equal(2, await InTransactionAsync(async (app, journal) =>
            {
                await Exec(app, "UPDATE payments SET amount = 20.00, description = 'corrigido' WHERE payment_id = @id", id);
                return await journal.RecordAsync(id, new PaymentAmended("valor errado"), expectedVersion: 1);
            }));
        }

        var history = await HistoryAsync(id);
        Assert.Equal([ChangeKind.Created, ChangeKind.Amended], history.Entries.Select(e => e.Kind));
        Assert.Equal(["maria", "joao"], history.Entries.Select(e => e.PerformedBy));
        Assert.Equal("valor errado", history.Entries[1].Reason);
        Assert.Contains(new FieldChange("amount", 10.50m, 20.00m), history.Entries[1].Changes);
        Assert.Contains(new FieldChange("description", null, "corrigido"), history.Entries[1].Changes);
        Assert.Equal("10.50", history.AtVersion(1).State!.Amount.ToString(System.Globalization.CultureInfo.InvariantCulture));
        Assert.Equal(Method.Pix, history.Current.State!.Method);
        Assert.Equal(new DateOnly(2026, 11, 5), history.Current.State.CreatedOn);
    }

    [Fact]
    public async Task Gravar_sem_transacao_da_aplicacao_e_recusado()
    {
        await using var scope = Services.CreateAsyncScope();
        var journal = scope.ServiceProvider.GetRequiredService<IEventJournal<PaymentState, Guid>>();
        var ex = await Assert.ThrowsAsync<EventSourcingUsageException>(() => journal.RecordAsync(Guid.NewGuid(), new PaymentRegistered()));
        Assert.Contains("transação", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Rollback_da_aplicacao_desfaz_tabela_e_evento()
    {
        var id = Guid.NewGuid();
        await using (var scope = Services.CreateAsyncScope())
        {
            await using var app = await BeginAsync(scope.ServiceProvider);
            await Insert(app, id, 10m);
            await Journal(scope).RecordAsync(id, new PaymentRegistered());
            // sem commit: a aplicação desistiu
        }

        Assert.Null(await HistoryOrNullAsync(id));
        Assert.Equal(0L, await ScalarAsync("SELECT COUNT(*) FROM payments"));
    }

    [Fact]
    public async Task Versao_esperada_diferente_gera_conflito()
    {
        var id = await RegisterAsync(10m);
        await Assert.ThrowsAsync<ConcurrencyException>(() => InTransactionAsync(async (app, journal) =>
        {
            await Exec(app, "UPDATE payments SET amount = 11 WHERE payment_id = @id", id);
            return await journal.RecordAsync(id, new PaymentAmended(null), expectedVersion: 7);
        }));
        Assert.Single((await HistoryAsync(id)).Entries);
    }

    [Fact]
    public async Task Exclusao_fisica_exige_evento_antes_do_delete_e_restauracao_recria_a_linha_inteira()
    {
        var id = await RegisterAsync(10.50m);
        await ExecAsync($"UPDATE payments SET cost_center = 'CC-100' WHERE payment_id = '{id}'");
        await SyncAsync(id);   // a coluna não mapeada não gera evento, mas atualiza a cópia

        // ordem errada: DELETE antes do evento
        await Assert.ThrowsAsync<EventSourcingUsageException>(() => InTransactionAsync(async (app, journal) =>
        {
            await Exec(app, "DELETE FROM payments WHERE payment_id = @id", id);
            return await journal.RecordAsync(id, new PaymentDeleted("duplicado"));
        }));

        // ordem certa
        Assert.Equal(2, await InTransactionAsync(async (app, journal) =>
        {
            var v = await journal.RecordAsync(id, new PaymentDeleted("duplicado"));
            await Exec(app, "DELETE FROM payments WHERE payment_id = @id", id);
            return v;
        }));
        Assert.Equal(0L, await ScalarAsync("SELECT COUNT(*) FROM payments"));
        Assert.True((await HistoryAsync(id)).Current.IsDeleted);

        Assert.Equal(3, await InTransactionAsync((_, journal) => journal.RestoreRowAsync(id, new PaymentRestored("engano"))));
        Assert.Equal("CC-100", await ScalarAsync($"SELECT cost_center FROM payments WHERE payment_id = '{id}'"));
        Assert.Equal(10.50m, await ScalarAsync($"SELECT amount FROM payments WHERE payment_id = '{id}'"));

        var history = await HistoryAsync(id);
        Assert.False(history.Current.IsDeleted);
        Assert.Contains(new FieldChange("isDeleted", true, false), history.Entries[2].Changes);
    }

    [Fact]
    public async Task Mudancas_feitas_direto_no_banco_sao_registradas_pela_sincronizacao_e_pela_reconciliacao()
    {
        var changed = await RegisterAsync(10m);
        var deleted = await RegisterAsync(20m);
        await ImportBaselineAsync();   // marca a carga inicial como concluída: linhas novas viram "incluídas por fora"

        await ExecAsync($"UPDATE payments SET amount = 99.90 WHERE payment_id = '{changed}'");
        Assert.Equal(2, await SyncAsync(changed));
        var history = await HistoryAsync(changed);
        Assert.Equal(EventSources.Legacy, history.Entries[1].Source);
        Assert.Equal("legacy-system", history.Entries[1].PerformedBy);
        Assert.Contains(new FieldChange("amount", 10m, 99.90m), history.Entries[1].Changes);

        await ExecAsync($"DELETE FROM payments WHERE payment_id = '{deleted}'");
        var inserted = Guid.NewGuid();
        await ExecAsync($"INSERT INTO payments VALUES ('{inserted.ToString().ToUpperInvariant()}', '{Customer}', 5.00, 'Pix', NULL, '2026-11-05', NULL)");

        var result = await ReconcileAsync();
        Assert.Equal(2, result.Recorded);
        Assert.Equal(0, result.Failed);
        Assert.Equal("es-row-deleted-externally", Assert.Single((await HistoryAsync(deleted)).Entries.Skip(1)).EventType);
        Assert.Equal("es-row-registered-externally", (await HistoryAsync(inserted)).Entries[0].EventType);
        Assert.Equal(0, (await ReconcileAsync()).Recorded);   // nada novo: idempotente
    }

    [Fact]
    public async Task Carga_inicial_importa_linhas_existentes_uma_unica_vez()
    {
        await ExecAsync($"INSERT INTO payments VALUES ('{Guid.NewGuid()}', '{Customer}', 1.00, 'Pix', NULL, '2026-11-05', NULL)");
        await ExecAsync($"INSERT INTO payments VALUES ('{Guid.NewGuid()}', '{Customer}', 2.00, 'CreditCard', 'x', '2026-11-05', NULL)");

        Assert.Equal(2, (await ImportBaselineAsync()).Recorded);
        Assert.Equal(0, (await ImportBaselineAsync()).Recorded);

        await using var scope = Services.CreateAsyncScope();
        var all = await scope.ServiceProvider.GetRequiredService<IEventHistory<PaymentState, Guid>>().GetByPartitionAsync(Customer.ToString());
        Assert.Equal(2, all.Count);
        Assert.All(all, h => Assert.Equal(ChangeKind.Imported, h.Entries[0].Kind));
        Assert.All(all, h => Assert.Equal(EventSources.Import, h.Entries[0].Source));
    }

    [Fact]
    public async Task Excluidos_do_cliente_vem_do_historico()
    {
        var kept = await RegisterAsync(1m);
        var removed = await RegisterAsync(2m);
        await InTransactionAsync(async (app, journal) =>
        {
            var v = await journal.RecordAsync(removed, new PaymentDeleted("teste"));
            await Exec(app, "DELETE FROM payments WHERE payment_id = @id", removed);
            return v;
        });

        await using var scope = Services.CreateAsyncScope();
        var history = scope.ServiceProvider.GetRequiredService<IEventHistory<PaymentState, Guid>>();
        var deleted = await history.GetDeletedAsync(Customer.ToString());
        Assert.Equal(removed.ToString(), Assert.Single(deleted).StreamId);
        Assert.Equal(2m, deleted[0].Current.State!.Amount);

        var versions = await scope.ServiceProvider.GetRequiredService<IEventJournal<PaymentState, Guid>>().GetVersionsAsync([kept, removed]);
        Assert.Equal(1, versions[kept]);
        Assert.Equal(2, versions[removed]);
    }

    [Fact]
    public async Task Id_reutilizado_por_fora_abre_novo_ciclo_e_nao_continua_o_registro_excluido()
    {
        var id = await RegisterAsync(10.50m);
        await DeleteAsync(id);

        // TRUNCATE / backup / contador reposto: OUTRA entidade aparece com o mesmo id, direto no banco.
        await ExecAsync($"INSERT INTO payments VALUES ('{id}', '{Customer}', 777.00, 'CreditCard', 'outro registro', '2026-12-01', NULL)");
        Assert.Equal(3, await SyncAsync(id));

        var history = await HistoryAsync(id);
        var reused = history.Entries[2];
        Assert.Equal("es-row-id-reused", reused.EventType);
        Assert.Equal(ChangeKind.Created, reused.Kind);
        Assert.Equal(EventSources.Legacy, reused.Source);
        Assert.Equal([1, 1, 2], history.Entries.Select(e => e.Lifecycle));
        Assert.Equal([1, 1, 2], history.Versions.Select(v => v.Lifecycle));
        // novo registro: comparado com "nada", não com o excluído (seria 10.50 → 777.00 e isDeleted true → false)
        Assert.Contains(new FieldChange("amount", null, 777.00m), reused.Changes);
        Assert.DoesNotContain(reused.Changes, c => c.Field == "isDeleted");
        Assert.False(history.Current.IsDeleted);
        Assert.Equal(10.50m, history.AtVersion(1).State!.Amount);   // o registro antigo continua no histórico

        // não é restauração: a mesma linha não pode ser "restaurada" por cima do registro novo
        await Assert.ThrowsAsync<EventSourcingUsageException>(() =>
            InTransactionAsync((_, journal) => journal.RestoreRowAsync(id, new PaymentRestored("engano"))));
        Assert.Equal(3, await SyncAsync(id));   // idempotente
    }

    [Fact]
    public async Task Aplicacao_reutilizando_id_de_excluido_registra_novo_ciclo_com_kind_created()
    {
        var id = await RegisterAsync(1m);
        await DeleteAsync(id);

        Assert.Equal(3, await InTransactionAsync(async (app, journal) =>
        {
            await Insert(app, id, 2m);
            return await journal.RecordAsync(id, new PaymentRegistered());
        }));

        var history = await HistoryAsync(id);
        Assert.Equal([1, 1, 2], history.Entries.Select(e => e.Lifecycle));
        Assert.Contains(new FieldChange("amount", null, 2m), history.Entries[2].Changes);
        Assert.Equal(2m, history.Current.State!.Amount);
    }

    // ---------------------------------------------------------------- apoio

    private Task<long> DeleteAsync(Guid id) => InTransactionAsync(async (app, journal) =>
    {
        var v = await journal.RecordAsync(id, new PaymentDeleted("teste"));
        await Exec(app, "DELETE FROM payments WHERE payment_id = @id", id);
        return v;
    });

    private async Task<Guid> RegisterAsync(decimal amount)
    {
        var id = Guid.NewGuid();
        await InTransactionAsync(async (app, journal) =>
        {
            await Insert(app, id, amount);
            return await journal.RecordAsync(id, new PaymentRegistered());
        });
        return id;
    }

    private async Task<long> InTransactionAsync(Func<IAppTransaction, IEventJournal<PaymentState, Guid>, Task<long>> work)
    {
        await using var scope = Services.CreateAsyncScope();
        await using var app = await BeginAsync(scope.ServiceProvider);
        var version = await work(app, Journal(scope));
        await app.CommitAsync();
        return version;
    }

    private static IEventJournal<PaymentState, Guid> Journal(AsyncServiceScope scope) =>
        scope.ServiceProvider.GetRequiredService<IEventJournal<PaymentState, Guid>>();

    private async Task<long?> SyncAsync(Guid id)
    {
        await using var scope = Services.CreateAsyncScope();
        return await Journal(scope).SyncAsync(id);
    }

    private async Task<CaptureResult> ReconcileAsync()
    {
        await using var scope = Services.CreateAsyncScope();
        return await scope.ServiceProvider.GetServices<IExternalChangeCapture>().Single().ReconcileAsync();
    }

    private async Task<CaptureResult> ImportBaselineAsync()
    {
        await using var scope = Services.CreateAsyncScope();
        return await scope.ServiceProvider.GetServices<IExternalChangeCapture>().Single().ImportBaselineAsync();
    }

    private async Task<EntityHistory<PaymentState>> HistoryAsync(Guid id) =>
        await HistoryOrNullAsync(id) ?? throw new InvalidOperationException($"sem histórico para {id}");

    private async Task<EntityHistory<PaymentState>?> HistoryOrNullAsync(Guid id)
    {
        await using var scope = Services.CreateAsyncScope();
        return await scope.ServiceProvider.GetRequiredService<IEventHistory<PaymentState, Guid>>().GetAsync(id);
    }

    private static Task Insert(IAppTransaction app, Guid id, decimal amount) =>
        Exec(app, $"INSERT INTO payments (payment_id, customer_id, amount, method, description, created_on) VALUES (@id, '{Customer}', {amount.ToString(System.Globalization.CultureInfo.InvariantCulture)}, 'Pix', NULL, '2026-11-05')", id);

    private static async Task Exec(IAppTransaction app, string sql, Guid id)
    {
        await using var cmd = app.Connection.CreateCommand();
        cmd.Transaction = app.Transaction;
        cmd.CommandText = sql;
        var p = cmd.CreateParameter();
        p.ParameterName = "@id";
        p.Value = id.ToString();
        cmd.Parameters.Add(p);
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task ExecAsync(string sql)
    {
        await using var c = new MySqlConnection(ConnectionString);
        await c.OpenAsync();
        await using var cmd = new MySqlCommand(sql, c);
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task<object?> ScalarAsync(string sql)
    {
        await using var c = new MySqlConnection(ConnectionString);
        await c.OpenAsync();
        await using var cmd = new MySqlCommand(sql, c);
        return await cmd.ExecuteScalarAsync();
    }
}

/// <summary>Aplicação usando MySqlConnector direto, informando a transação com IEventStoreTransaction.Enlist.</summary>
[Collection(MySqlTestGroup.Name)]
public class JournalWithMySqlConnectorTests(MySqlContainerFixture mysql) : JournalScenarios(mysql)
{
    protected override void ConfigureProvider(IServiceCollection services, EventSourcingBuilder es, string connectionString) =>
        es.UseMySql(connectionString);

    protected override async Task<IAppTransaction> BeginAsync(IServiceProvider scope)
    {
        var connection = new MySqlConnection(ConnectionString);
        await connection.OpenAsync();
        var tx = await connection.BeginTransactionAsync();
        scope.GetRequiredService<IEventStoreTransaction>().Enlist(tx);
        return new ConnectorTransaction(connection, tx);
    }

    private sealed class ConnectorTransaction(MySqlConnection connection, MySqlTransaction tx) : IAppTransaction
    {
        public DbConnection Connection => connection;
        public DbTransaction Transaction => tx;
        public Task CommitAsync() => tx.CommitAsync();
        public async ValueTask DisposeAsync()
        {
            await tx.DisposeAsync();
            await connection.DisposeAsync();
        }
    }
}

/// <summary>Aplicação usando Marraia.MySql (MySql.Data): o evento entra na transação do IUnitOfWork.</summary>
[Collection(MySqlTestGroup.Name)]
public class JournalWithMarraiaMySqlTests(MySqlContainerFixture mysql) : JournalScenarios(mysql)
{
    protected override void ConfigureProvider(IServiceCollection services, EventSourcingBuilder es, string connectionString)
    {
        services.AddMySql(connectionString);   // Marraia.MySql, como a aplicação já faz
        es.UseMarraiaMySql();
    }

    protected override Task<IAppTransaction> BeginAsync(IServiceProvider scope)
    {
        var uow = scope.GetRequiredService<IUnitOfWork>().BeginTransaction();
        var tx = (DbTransaction)scope.GetRequiredService<ITransactionBase>().GetDbTransaction();
        return Task.FromResult<IAppTransaction>(new UnitOfWorkTransaction(uow, tx));
    }

    private sealed class UnitOfWorkTransaction(Marraia.MySql.UoW.UnitOfWork uow, DbTransaction tx) : IAppTransaction
    {
        private bool _committed;
        public DbConnection Connection => tx.Connection!;
        public DbTransaction Transaction => tx;
        public Task CommitAsync()
        {
            _committed = uow.Commit();
            return Task.CompletedTask;
        }
        public ValueTask DisposeAsync()
        {
            if (!_committed) uow.Rollback();
            uow.Dispose();
            return ValueTask.CompletedTask;
        }
    }
}

/// <summary>Os mesmos cenários com os eventos em OUTRO banco (outbox + entrega): o comportamento visto pela aplicação é o mesmo.</summary>
[Collection(MySqlTestGroup.Name)]
public sealed class JournalWithMySqlConnectorAndSeparateEventLogTests(MySqlContainerFixture mysql) : JournalWithMySqlConnectorTests(mysql)
{
    private string _log = null!;

    protected override async Task BeforeConfigureAsync() => _log = MySql.ConnectionString(await MySql.CreateEmptyDatabaseAsync());

    protected override void ConfigureProvider(IServiceCollection services, EventSourcingBuilder es, string connectionString)
    {
        base.ConfigureProvider(services, es, connectionString);
        es.UseSeparateMySqlEventLog(_log, o => o.PollInterval = TimeSpan.FromMilliseconds(100));
    }
}

/// <summary>Marraia.MySql (MySql.Data) no banco do estado e o log em outro banco MySQL.</summary>
[Collection(MySqlTestGroup.Name)]
public sealed class JournalWithMarraiaMySqlAndSeparateEventLogTests(MySqlContainerFixture mysql) : JournalWithMarraiaMySqlTests(mysql)
{
    private string _log = null!;

    protected override async Task BeforeConfigureAsync() => _log = MySql.ConnectionString(await MySql.CreateEmptyDatabaseAsync());

    protected override void ConfigureProvider(IServiceCollection services, EventSourcingBuilder es, string connectionString)
    {
        base.ConfigureProvider(services, es, connectionString);
        es.UseSeparateMySqlEventLog(_log, o => o.PollInterval = TimeSpan.FromMilliseconds(100));
    }
}
