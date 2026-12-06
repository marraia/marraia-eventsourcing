using Marraia.EventSourcing.Aggregates;
using Marraia.EventSourcing.DependencyInjection;
using Marraia.EventSourcing.Events;
using Marraia.EventSourcing.History;
using Marraia.EventSourcing.Metadata;
using Marraia.EventSourcing.Relational;
using Marraia.EventSourcing.Relational.Aggregates;
using Marraia.EventSourcing.Relational.Connections;
using Marraia.EventSourcing.Relational.Schema;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MySqlConnector;

namespace Marraia.EventSourcing.MySql.Tests.Aggregates;

// ---------------------------------------------------------------- domínio de teste (modo Event Sourcing)

public enum OrderStatus { Open, Shipped, Cancelled }

public sealed record OrderState(Guid OrderId, Guid CustomerId, decimal Total, OrderStatus Status, int Items);

[EventType("test-order-placed", Kind = ChangeKind.Created)]
public sealed record OrderPlaced(Guid OrderId, Guid CustomerId) : IDomainEvent;

[EventType("test-order-item-added", Kind = ChangeKind.Amended)]
public sealed record OrderItemAdded(string Sku, decimal Price) : IDomainEvent;

[EventType("test-order-shipped", Kind = ChangeKind.Amended)]
public sealed record OrderShipped : IDomainEvent;

[EventType("test-order-cancelled", Kind = ChangeKind.Deleted)]
public sealed record OrderCancelled(string? Reason) : IDomainEvent, IHasReason;

[EventType("test-order-reopened", Kind = ChangeKind.Restored)]
public sealed record OrderReopened(string? Reason) : IDomainEvent, IHasReason;

public sealed class Order : AggregateRoot<Guid>, IHasState<OrderState>
{
    private Order() { }

    public Guid CustomerId { get; private set; }
    public decimal Total { get; private set; }
    public OrderStatus Status { get; private set; }
    public int Items { get; private set; }

    public static Order Place(Guid id, Guid customerId)
    {
        var order = new Order();
        order.Raise(new OrderPlaced(id, customerId));
        return order;
    }

    public void AddItem(string sku, decimal price)
    {
        if (Status != OrderStatus.Open) throw new InvalidOperationException("Pedido fechado.");
        if (price <= 0) throw new InvalidOperationException("Preço inválido.");
        Raise(new OrderItemAdded(sku, price));
    }

    public void Ship()
    {
        if (Items == 0) throw new InvalidOperationException("Pedido vazio.");
        Raise(new OrderShipped());
    }

    public void Cancel(string reason) => Raise(new OrderCancelled(reason));

    public void Reopen(string reason) => Raise(new OrderReopened(reason));

    protected override void When(IDomainEvent domainEvent)
    {
        switch (domainEvent)
        {
            case OrderPlaced e: Id = e.OrderId; CustomerId = e.CustomerId; Status = OrderStatus.Open; break;
            case OrderItemAdded e: Total += e.Price; Items++; break;
            case OrderShipped: Status = OrderStatus.Shipped; break;
            case OrderCancelled: Status = OrderStatus.Cancelled; break;
            case OrderReopened: Status = OrderStatus.Open; break;
        }
    }

    public OrderState ToState() => new(Id, CustomerId, Total, Status, Items);
}

/// <summary>Projeção inline de exemplo: tabela de leitura atualizada na mesma transação dos eventos.</summary>
public sealed class OrderSummaryProjection : IRelationalInlineProjection<Order>
{
    public async Task ApplyAsync(RelationalProjectionContext context, Order order, IReadOnlyList<StoredEvent> events, CancellationToken cancellationToken)
    {
        var sql = order.IsDeleted
            ? "DELETE FROM order_summary WHERE order_id = @id"
            : """
              INSERT INTO order_summary (order_id, customer_id, total, status, version) VALUES (@id, @c, @t, @s, @v)
              ON DUPLICATE KEY UPDATE total = @t, status = @s, version = @v
              """;
        await using var cmd = context.Connection.CreateCommand();
        cmd.Transaction = context.Transaction;
        cmd.CommandText = sql;
        Add(cmd, "@id", order.Id.ToString());
        Add(cmd, "@c", order.CustomerId.ToString());
        Add(cmd, "@t", order.Total);
        Add(cmd, "@s", order.Status.ToString());
        Add(cmd, "@v", events[^1].Version);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    private static void Add(System.Data.Common.DbCommand cmd, string name, object value)
    {
        var p = cmd.CreateParameter();
        p.ParameterName = name;
        p.Value = value;
        cmd.Parameters.Add(p);
    }
}

/// <summary>Modo Event Sourcing puro: agregado, concorrência, exclusão/restauração, histórico e projeção inline.</summary>
public abstract class EventSourcedScenarios(MySqlContainerFixture mysql) : IAsyncLifetime
{
    private static readonly Guid Customer = Guid.Parse("55555555-5555-5555-5555-555555555555");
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
            CREATE TABLE order_summary (
                order_id    CHAR(36)      NOT NULL PRIMARY KEY,
                customer_id CHAR(36)      NOT NULL,
                total       DECIMAL(18,2) NOT NULL,
                status      VARCHAR(20)   NOT NULL,
                version     BIGINT        NOT NULL)
            """);

        var services = new ServiceCollection().AddLogging();
        services.AddEventSourcing(es =>
        {
            es.UseMySql(_state)
              .AddEventTypesFromAssemblyContaining<OrderPlaced>()
              .ConfigureRelational(o => o.SchemaMode = SchemaMode.Auto)
              .AddEventSourced<Order, Guid>("order", s => s
                  .PartitionBy(o => o.CustomerId)
                  .Project<OrderSummaryProjection>());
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
    public async Task Comandos_viram_eventos_e_o_estado_vem_deles()
    {
        var id = Guid.NewGuid();
        using (EventContextScope.Begin("maria"))
            Assert.Equal(1, await WithRepo(r => r.CreateAsync(Order.Place(id, Customer))));
        using (EventContextScope.Begin("joao"))
        {
            Assert.Equal(3, await WithRepo(r => r.UpdateAsync(id, o => { o.AddItem("A", 10.50m); o.AddItem("B", 4.50m); }, expectedVersion: 1)));
            Assert.Equal(4, await WithRepo(r => r.UpdateAsync(id, o => o.Ship())));
        }

        var order = await WithRepo(r => r.GetAsync(id));
        Assert.Equal((15.00m, OrderStatus.Shipped, 2, 4L), (order.Total, order.Status, order.Items, order.Version));

        // viagem no tempo pelo agregado
        var v2 = await WithRepo(r => r.FindAtVersionAsync(id, 2));
        Assert.Equal((10.50m, OrderStatus.Open), (v2!.Total, v2.Status));

        // o histórico, a comparação e a auditoria são os mesmos do modo Histórico de eventos
        var history = await HistoryAsync(id);
        Assert.Equal(["maria", "joao", "joao", "joao"], history.Entries.Select(e => e.PerformedBy));
        Assert.Equal([ChangeKind.Created, ChangeKind.Amended, ChangeKind.Amended, ChangeKind.Amended], history.Entries.Select(e => e.Kind));
        Assert.Contains(new FieldChange("total", 10.50m, 15.00m), history.Entries[2].Changes);
        Assert.Contains(new FieldChange("status", OrderStatus.Open, OrderStatus.Shipped), history.Diff(1, 4));
        Assert.Null(history.Events[0].RowImage);   // sem tabela de estado: nada de cópia de linha

        await using var scope = _services.CreateAsyncScope();
        var audit = await scope.ServiceProvider.GetRequiredService<IEventHistory<OrderState, Guid>>().GetByPartitionAsync(Customer.ToString());
        Assert.Contains(audit, h => h.StreamId == id.ToString());
    }

    [Fact]
    public async Task Regra_do_agregado_e_versao_esperada_protegem_a_gravacao()
    {
        var id = Guid.NewGuid();
        await WithRepo(r => r.CreateAsync(Order.Place(id, Customer)));

        await Assert.ThrowsAsync<InvalidOperationException>(() => WithRepo(r => r.UpdateAsync(id, o => o.Ship())));   // pedido vazio
        await WithRepo(r => r.UpdateAsync(id, o => o.AddItem("A", 1m)));
        var conflict = await Assert.ThrowsAsync<ConcurrencyException>(() => WithRepo(r => r.UpdateAsync(id, o => o.AddItem("B", 1m), expectedVersion: 1)));
        Assert.Equal(2, conflict.ActualVersion);

        await Assert.ThrowsAsync<ConcurrencyException>(() => WithRepo(r => r.CreateAsync(Order.Place(id, Customer))));   // id já usado
        await Assert.ThrowsAsync<StreamNotFoundException>(() => WithRepo(r => r.UpdateAsync(Guid.NewGuid(), o => o.Ship())));

        Assert.Equal(2, (await WithRepo(r => r.GetAsync(id))).Version);   // nada gravado pelas tentativas que falharam
    }

    [Fact]
    public async Task Gravacoes_concorrentes_nao_perdem_eventos()
    {
        var id = Guid.NewGuid();
        await WithRepo(r => r.CreateAsync(Order.Place(id, Customer)));

        await Task.WhenAll(Enumerable.Range(0, 10).Select(i => WithRepo(r => r.UpdateAsync(id, o => o.AddItem($"S{i}", 1m)))));

        var order = await WithRepo(r => r.GetAsync(id));
        Assert.Equal((10, 10m, 11L), (order.Items, order.Total, order.Version));
    }

    [Fact]
    public async Task Exclusao_e_um_evento_e_restaurar_e_outro()
    {
        var id = Guid.NewGuid();
        await WithRepo(r => r.CreateAsync(Order.Place(id, Customer)));
        await WithRepo(r => r.UpdateAsync(id, o => o.AddItem("A", 7m)));
        Assert.Equal(1L, await ScalarAsync($"SELECT COUNT(*) FROM order_summary WHERE order_id = '{id}'"));

        await WithRepo(r => r.UpdateAsync(id, o => o.Cancel("cliente desistiu")));
        Assert.Equal(0L, await ScalarAsync($"SELECT COUNT(*) FROM order_summary WHERE order_id = '{id}'"));   // a projeção deixou de mostrar
        await Assert.ThrowsAsync<StreamNotFoundException>(() => WithRepo(r => r.GetAsync(id)));
        // a regra do agregado roda primeiro; se ela deixar passar, a biblioteca recusa qualquer evento que não seja restauração
        await Assert.ThrowsAsync<InvalidOperationException>(() => WithRepo(r => r.UpdateAsync(id, o => o.AddItem("B", 1m))));
        await Assert.ThrowsAsync<StreamNotFoundException>(() => WithRepo(r => r.UpdateAsync(id, o => o.Ship())));
        Assert.True((await WithRepo(r => r.FindAsync(id)))!.IsDeleted);

        await using (var scope = _services.CreateAsyncScope())
            Assert.Single(await scope.ServiceProvider.GetRequiredService<IEventHistory<OrderState, Guid>>().GetDeletedAsync(Customer.ToString()),
                h => h.StreamId == id.ToString());

        await WithRepo(r => r.UpdateAsync(id, o => o.Reopen("engano")));
        var order = await WithRepo(r => r.GetAsync(id));
        Assert.Equal((OrderStatus.Open, 7m, 4L), (order.Status, order.Total, order.Version));
        Assert.Equal(1L, await ScalarAsync($"SELECT COUNT(*) FROM order_summary WHERE order_id = '{id}'"));

        var history = await HistoryAsync(id);
        Assert.Equal(["cliente desistiu", "engano"], history.Entries.Skip(2).Select(e => e.Reason));
    }

    [Fact]
    public async Task Projecao_inline_esta_na_mesma_transacao_e_pode_ser_reconstruida()
    {
        var id = Guid.NewGuid();
        await WithRepo(r => r.CreateAsync(Order.Place(id, Customer)));
        await WithRepo(r => r.UpdateAsync(id, o => o.AddItem("A", 3m)));
        Assert.Equal("3.00", Convert.ToString(await ScalarAsync($"SELECT total FROM order_summary WHERE order_id = '{id}'"), System.Globalization.CultureInfo.InvariantCulture));

        // projeção perdida/corrompida: reconstrói a partir dos eventos
        await ExecAsync("DELETE FROM order_summary");
        await using var scope = _services.CreateAsyncScope();
        Assert.True(await scope.ServiceProvider.GetRequiredService<IProjectionRebuilder<Order>>().RebuildAsync() >= 1);
        Assert.Equal(2L, await ScalarAsync($"SELECT version FROM order_summary WHERE order_id = '{id}'"));
    }

    [Fact]
    public async Task Transacao_da_aplicacao_desfaz_eventos_e_projecao_juntos()
    {
        var id = Guid.NewGuid();
        await using (var scope = _services.CreateAsyncScope())
        {
            await using var c = new MySqlConnection(_state);
            await c.OpenAsync();
            await using var tx = await c.BeginTransactionAsync();
            scope.ServiceProvider.GetRequiredService<IEventStoreTransaction>().Enlist(tx);
            await scope.ServiceProvider.GetRequiredService<IAggregateRepository<Order, Guid>>().CreateAsync(Order.Place(id, Customer));
            await tx.RollbackAsync();
        }

        Assert.Null(await WithRepo(r => r.FindAsync(id)));
        Assert.Equal(0L, await ScalarAsync($"SELECT COUNT(*) FROM order_summary WHERE order_id = '{id}'"));
    }

    // ---------------------------------------------------------------- apoio

    private async Task<T> WithRepo<T>(Func<IAggregateRepository<Order, Guid>, Task<T>> work)
    {
        await using var scope = _services.CreateAsyncScope();
        return await work(scope.ServiceProvider.GetRequiredService<IAggregateRepository<Order, Guid>>());
    }

    private async Task<EntityHistory<OrderState>> HistoryAsync(Guid id)
    {
        await using var scope = _services.CreateAsyncScope();
        return await scope.ServiceProvider.GetRequiredService<IEventHistory<OrderState, Guid>>().GetAsync(id)
            ?? throw new InvalidOperationException($"sem histórico para {id}");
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
public sealed class EventSourcedSameDatabaseTests(MySqlContainerFixture mysql) : EventSourcedScenarios(mysql);

[Collection(MySqlTestGroup.Name)]
public sealed class EventSourcedSeparateDatabaseTests(MySqlContainerFixture mysql) : EventSourcedScenarios(mysql)
{
    protected override async Task BeforeConfigureAsync() =>
        LogConnectionString = MySql.ConnectionString(await MySql.CreateEmptyDatabaseAsync());
}

public sealed class EventSourcedRegistrationTests
{
    [Fact]
    public void Nome_ou_estado_repetido_entre_agregado_e_journal_e_recusado()
    {
        var message = Assert.Throws<EventSourcingUsageException>(() => new ServiceCollection().AddEventSourcing(es => es
            .UseMySql("Server=x")
            .AddEventSourced<Order, Guid>("order")
            .AddEventSourced<Order, Guid>("order"))).Message;
        Assert.Contains("o agregado 'order'", message);
    }
}
