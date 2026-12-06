# Como usar a Marraia.EventSourcing

> **Estado:** MVP. Implementados e testados (MySQL): o modo **Histórico de eventos** (estilo B) e o modo
> **Event Sourcing** (agregado, repositório, projeções inline e reconstrução). Ainda não: o estilo A, `ProjectState`
> e `ProjectAsync`. Nomes podem mudar até a versão 1.0.

> **Novo em Event Sourcing?** Comece pelos [Conceitos](conceitos.md): o que é Event Sourcing, o que é o Histórico de
> eventos e a diferença entre os dois, com um exemplo do zero.

A biblioteca tem **dois modos**, sobre o mesmo núcleo. Escolha por entidade, não por sistema: os dois podem
conviver na mesma aplicação.

| | **Event Sourcing** | **Histórico de eventos** |
|---|---|---|
| Para quê | entidade nova, sem tabela legada | entidade que **já tem uma tabela** da qual outros processos dependem |
| Fonte da verdade do estado | **os eventos** | **a tabela** |
| Fonte da verdade do histórico | os eventos | os eventos |
| A tabela muda de estrutura? | não há tabela de estado obrigatória; projeções são tabelas suas | **nunca**: a biblioteca só lê e grava as colunas mapeadas |
| Quem grava o estado | a biblioteca (eventos e projeções) | **o seu sistema** (estilo B) ou a biblioteca (estilo A) |
| Exclusão | um evento; o estado deixa de mostrar o registro | DELETE físico ou lógico **na sua tabela**, como hoje |
| Mudanças feitas direto no banco | não existem (só a biblioteca grava) | detectadas e registradas como "fora do sistema" |
| Histórico, comparação, viagem no tempo, auditoria | sim | sim |
| É Event Sourcing de verdade? | **sim** | não: é um **histórico de eventos de domínio** ao lado do estado |

**Como escolher:**

```
A entidade já existe numa tabela que outros processos leem ou gravam?
├── sim → Histórico de eventos
│         ├── quer manter seu repositório e suas regras como estão? → estilo B (RecordAsync)   ← caso mais comum
│         └── quer levar as regras para um agregado?               → estilo A (repositório da biblioteca)
└── não → Event Sourcing
```

---

## Passo a passo

Os dois roteiros abaixo são o mínimo para colocar cada modo de pé. Os dois usam o mesmo `AddEventSourcing` e podem
estar na mesma aplicação. Exemplos reais, rodando: a [POC](https://github.com/marraia/poc-eventsourcing-library) usa o Histórico de eventos em `payments` e
`invoices` e o Event Sourcing puro em pedidos.

### A. Histórico de eventos: tenho uma tabela e quero o histórico dela

**1. Descreva o estado** com as colunas que o histórico acompanha (record simples):

```csharp
public sealed record PaymentState(Guid PaymentId, Guid CustomerId, decimal Amount, string Method);
```

**2. Declare os eventos** (nome estável e `Kind`; o motivo vem de `IHasReason`):

```csharp
[EventType("payment-registered", Kind = ChangeKind.Created)]  public sealed record PaymentRegistered : IDomainEvent;
[EventType("payment-amended",    Kind = ChangeKind.Amended)]  public sealed record PaymentAmended(string? Reason) : IDomainEvent, IHasReason;
[EventType("payment-deleted",    Kind = ChangeKind.Deleted)]  public sealed record PaymentDeleted(string Reason) : IDomainEvent, IHasReason;
[EventType("payment-restored",   Kind = ChangeKind.Restored)] public sealed record PaymentRestored(string? Reason) : IDomainEvent, IHasReason;
```

**3. Registre** a tabela, a chave e as colunas (a tabela nunca é alterada):

```csharp
services.AddMySql(connectionString);                       // Marraia.MySql, como nos sistemas existentes
services.AddEventSourcing(es => es
    .UseMarraiaMySql()                                     // mesma conexão e transação do IUnitOfWork
    .AddEventTypesFromAssemblyContaining<PaymentRegistered>()
    .AddEventJournal<PaymentState, Guid>("payment", j => j
        .Table("payments", t => t
            .Key(x => x.PaymentId, "payment_id")
            .Column(x => x.CustomerId, "customer_id")
            .Column(x => x.Amount, "amount")
            .Column(x => x.Method, "method"))
        .PartitionBy(x => x.CustomerId)                    // auditoria por cliente
        .DetectExternalChanges(TimeSpan.FromMinutes(1))    // o que o legado grava direto na tabela
        .ImportBaselineOnStartup()));                      // linhas que já existiam
```

**4. Em cada comando**, grave a tabela como sempre e chame `RecordAsync` **na mesma transação**:

```csharp
await journal.SyncAsync(id, ct);                            // antes: registra mudança do legado, se houver
using var uow = unitOfWork.BeginTransaction();              // IUnitOfWork do Marraia.MySql
await payments.UpdateAsync(id, amount, ct);                 // o seu repositório, sem mudança
await journal.RecordAsync(id, new PaymentAmended(reason), expectedVersion, ct);
uow.Commit();                                               // tabela + evento: tudo ou nada
// exclusão: RecordAsync(id, new PaymentDeleted(...)) ANTES do DELETE; restauração: RestoreRowAsync(...)
```

**5. Leia** o histórico, o diff e a auditoria com `IEventHistory<PaymentState, Guid>` (seção 4).

**6. Produção:** gere o script do schema para a GMUD (seção 5) e use `SchemaMode.Validate`.

Na POC: [`DependencyInjection.cs`](https://github.com/marraia/poc-eventsourcing-library/blob/main/src/Payments.Infrastructure/DependencyInjection.cs),
[`InvoiceCommands.cs`](https://github.com/marraia/poc-eventsourcing-library/blob/main/src/Payments.Application/Invoices/InvoiceCommands.cs). Detalhes: seção 3.

### B. Event Sourcing puro: entidade nova, os eventos são a fonte da verdade

**1. Declare os eventos** com todos os dados do fato (eles são a única fonte do estado):

```csharp
[EventType("order-placed",     Kind = ChangeKind.Created)]  public sealed record OrderPlaced(Guid OrderId, Guid CustomerId) : IDomainEvent;
[EventType("order-item-added", Kind = ChangeKind.Amended)]  public sealed record OrderItemAdded(string Sku, int Quantity, decimal UnitPrice) : IDomainEvent;
[EventType("order-deleted",    Kind = ChangeKind.Deleted)]  public sealed record OrderDeleted(string Reason) : IDomainEvent, IHasReason;
[EventType("order-restored",   Kind = ChangeKind.Restored)] public sealed record OrderRestored(string? Reason) : IDomainEvent, IHasReason;
```

**2. Escreva o agregado:** os comandos validam e chamam `Raise`; o `When` só aplica; `ToState()` é o que aparece no
histórico (seção 2.1):

```csharp
public sealed class Order : AggregateRoot<Guid>, IHasState<OrderState>
{
    private Order() { }   // usado pela biblioteca para reconstruir

    public static Order Place(Guid id, Guid customerId)
    {
        var order = new Order();
        order.Raise(new OrderPlaced(id, customerId));
        return order;
    }

    public void AddItem(string sku, int qty, decimal price)
    {
        if (Status != OrderStatus.Open) throw new DomainException("Pedido fechado.");   // regra
        Raise(new OrderItemAdded(sku, qty, price));                                    // fato
    }

    protected override void When(IDomainEvent e) { /* só atribuições, por tipo de evento */ }

    public OrderState ToState() => new(Id, CustomerId, Total, Status);
}
```

**3. Registre** o agregado (sem tabela de estado; a projeção é opcional):

```csharp
services.AddEventSourcing(es => es
    .UseMarraiaMySql()
    .AddEventTypesFromAssemblyContaining<OrderPlaced>()
    .AddEventSourced<Order, Guid>("order", s => s
        .PartitionBy(o => o.CustomerId)
        .Project<OrdersReadProjection>()));                // opcional: tabela de leitura na mesma transação
```

**4. Nos comandos**, use o repositório (sem Unit of Work, sem `RecordAsync`):

```csharp
await orders.CreateAsync(Order.Place(Guid.CreateVersion7(), customerId), ct);
await orders.UpdateAsync(orderId, o => o.AddItem(sku, qty, price), expectedVersion, ct);   // 409 se a versão mudou
```

**5. Leia:** `orders.GetAsync(id)` (estado atual), `orders.FindAtVersionAsync(id, n)` (viagem no tempo) e
`IEventHistory<OrderState, Guid>` (histórico, diff, auditoria, excluídos), igual ao outro modo.

**6. Projeções:** implemente `IRelationalInlineProjection<Order>` gravando a partir do estado do agregado e reconstrua
quando precisar com `IProjectionRebuilder<Order>.RebuildAsync()` (seção 2.4).

Na POC: [`Order.cs`](https://github.com/marraia/poc-eventsourcing-library/blob/main/src/Payments.Domain/Orders/Order.cs),
[`OrderUseCases.cs`](https://github.com/marraia/poc-eventsourcing-library/blob/main/src/Payments.Application/Orders/OrderUseCases.cs),
[`OrdersReadProjection.cs`](https://github.com/marraia/poc-eventsourcing-library/blob/main/src/Payments.Infrastructure/Orders/OrdersReadProjection.cs). Detalhes: seção 2.

### Resumo

| | A. Histórico de eventos | B. Event Sourcing puro |
|---|---|---|
| Registro | `AddEventJournal<TState, TKey>` | `AddEventSourced<TAggregate, TKey>` |
| Você escreve | o estado (record), os eventos e um `RecordAsync` por comando | os eventos e o agregado (regras + `When`) |
| A biblioteca grava | o evento ao lado da sua gravação | os eventos e as projeções |
| Seu acesso a dados | continua igual | não existe para o estado (só projeções, se quiser) |
| Leitura do histórico | `IEventHistory<TState, TKey>` | `IEventHistory<TState, TKey>` |

---

## 1. Conceitos comuns aos dois modos

### 1.1 Eventos

Um evento é um fato que **já aconteceu**, com nome no passado e com a intenção de negócio:

```csharp
using Marraia.EventSourcing.Events;

[EventType("payment-amended", Kind = ChangeKind.Amended)]
public sealed record PaymentAmended(string Reason) : IDomainEvent, IHasReason;
```

- **`[EventType("nome")]`** é o nome gravado no banco. Ele **nunca muda**, mesmo que a classe C# mude de nome ou de namespace.
  Use kebab-case: `payment-amended`.
- **`Kind`** diz como o evento aparece no histórico e na auditoria: `Created`, `Amended`, `Deleted`, `Restored`, `Imported` ou `Other`.
- **`IHasReason`** faz o motivo aparecer no histórico.
- O id da entidade **não precisa** estar no evento: ele vai no envelope (`stream_id`).
- Se o formato do evento mudar no futuro, use `Version = 2` e um *upcaster* (v1). O evento gravado nunca é reescrito.

### 1.2 Envelope e metadados

Cada evento é gravado com dados que você **não** precisa passar:

| Campo | De onde vem |
|---|---|
| `stream_type` + `stream_id` | o tipo registrado (`"payment"`) e o id da entidade |
| `version` | 1, 2, 3… por entidade, sem buracos |
| `occurred_at` | `TimeProvider` (UTC, microssegundos) |
| `performed_by` | o usuário autenticado (`ClaimsPrincipal`), via `Marraia.EventSourcing.AspNetCore` |
| `correlation_id` | o trace da requisição |
| `source` | `api`, `import`, `legacy` ou o valor que você definir |

Em workers e jobs, sem `HttpContext`:

```csharp
using (metadata.BeginScope(performedBy: "job-fechamento-mensal"))
{
    // gravações aqui saem com esse autor
}
```

### 1.3 Estado (`TState`)

O **estado** é um `record` com os campos que aparecem no histórico e na comparação de versões:

```csharp
public sealed record PaymentState(
    Guid PaymentId, Guid CustomerId, decimal Amount, string Currency,
    DateOnly PaymentDate, PaymentMethod Method, string? Description);
```

No Histórico de eventos ele espelha as colunas mapeadas da tabela; no Event Sourcing é o que o agregado expõe
em `ToState()`.

### 1.4 Registro na injeção de dependência

```csharp
builder.Services.AddEventSourcing(es => es
    .UseMySql(builder.Configuration.GetConnectionString("Main")!)
    .AddEventTypesFromAssemblyContaining<PaymentAmended>()
    // ... entidades (seções 2 e 3)
);
```

`AddEventTypesFromAssemblyContaining` registra todos os eventos com `[EventType]` do assembly. O startup falha se
houver evento sem o atributo, nome repetido ou upcaster faltando: erro de configuração aparece no deploy, não em produção.

---

## 2. Modo Event Sourcing

Os eventos **são** a entidade. O estado atual é calculado a partir deles. Não existe tabela de estado obrigatória:
se você quiser uma tabela para consultas, ela é uma **projeção** atualizada na mesma transação e que pode ser
reconstruída a qualquer momento a partir dos eventos.

Usa as mesmas tabelas do outro modo: `es_streams` (versão e trava de cada entidade, sem cópia de linha nem impressão
digital) e `es_events` (ou `es_outbox`, com os eventos em outro banco). Nenhuma tabela nova.

### 2.1 O agregado

```csharp
public sealed record OrderState(Guid OrderId, Guid CustomerId, decimal Total, OrderStatus Status);

public sealed class Order : AggregateRoot<Guid>, IHasState<OrderState>
{
    private Order() { }   // a biblioteca usa este construtor para reconstruir (pode ser privado)

    public Guid CustomerId { get; private set; }
    public decimal Total { get; private set; }
    public OrderStatus Status { get; private set; }

    // Comandos: validam as regras e emitem eventos. Nunca alteram o estado diretamente.
    public static Order Place(Guid id, Guid customerId)
    {
        var order = new Order();
        order.Raise(new OrderPlaced(id, customerId));
        return order;
    }

    public void AddItem(string sku, decimal price)
    {
        if (Status != OrderStatus.Open) throw new DomainException("Pedido fechado.");
        Raise(new OrderItemAdded(sku, price));
    }

    public void Cancel(string reason) => Raise(new OrderCancelled(reason));   // Kind = Deleted
    public void Reopen(string reason) => Raise(new OrderReopened(reason));    // Kind = Restored

    // When: só aplica o fato. Sem validação, sem DateTime.Now, sem efeitos colaterais.
    protected override void When(IDomainEvent e)
    {
        switch (e)
        {
            case OrderPlaced x: Id = x.OrderId; CustomerId = x.CustomerId; Status = OrderStatus.Open; break;
            case OrderItemAdded x: Total += x.Price; break;
            case OrderCancelled: Status = OrderStatus.Cancelled; break;
            case OrderReopened: Status = OrderStatus.Open; break;
        }
    }

    // O estado que aparece no histórico, na comparação entre versões e na auditoria.
    public OrderState ToState() => new(Id, CustomerId, Total, Status);
}
```

A regra de ouro: **o comando decide, o `When` aplica.** O `When` roda de novo toda vez que a entidade é lida,
então ele não pode ter lógica que dependa do momento ou falhar. A base cuida de `Id`, `Version` e `IsDeleted`
(pelo `Kind` do evento).

### 2.2 Configuração

```csharp
es.AddEventSourced<Order, Guid>("order", s => s
    .PartitionBy(o => o.CustomerId)            // agrupa a auditoria por cliente
    .Project<OrderSummaryProjection>());       // opcional: tabela de leitura, na mesma transação
```

Sem nenhuma projeção, o estado vem só da leitura dos eventos, o que basta para muitos casos. Implementando
`IHasState<TState>`, o agregado ganha também o `IEventHistory<TState, TKey>` (seção 4).

### 2.3 Comandos

```csharp
public sealed class AddItemHandler(IAggregateRepository<Order, Guid> orders)
{
    public Task<long> Handle(AddItem cmd, CancellationToken ct) =>
        orders.UpdateAsync(cmd.OrderId, order => order.AddItem(cmd.Sku, cmd.Price), cmd.ExpectedVersion, ct);
}

// criação (falha com ConcurrencyException se o id já foi usado)
await orders.CreateAsync(Order.Place(Guid.NewGuid(), customerId), ct);

// leitura
var order  = await orders.GetAsync(id, ct);             // 404 (StreamNotFoundException) se não existe ou está excluído
var any    = await orders.FindAsync(id, ct);            // inclusive excluído (order.IsDeleted)
var before = await orders.FindAtVersionAsync(id, 2, ct); // viagem no tempo
```

Numa única transação, o `UpdateAsync`:
1. trava a entidade (`es_streams`), lê os eventos e reconstrói o agregado;
2. confere a versão esperada (outro usuário alterou antes? → `ConcurrencyException`, que vira **409**);
3. executa o comando (a regra é do agregado);
4. grava os novos eventos, atualiza `es_streams` e as projeções inline.

Se qualquer passo falhar, nada é gravado. A transação é a da aplicação, se houver uma aberta (por exemplo, o
`IUnitOfWork` do `Marraia.MySql` ou `IEventStoreTransaction.Enlist`); senão, a biblioteca abre a sua.

### 2.4 Projeções inline

```csharp
public sealed class OrderSummaryProjection : IRelationalInlineProjection<Order>
{
    public async Task ApplyAsync(RelationalProjectionContext ctx, Order order,
                                 IReadOnlyList<StoredEvent> events, CancellationToken ct)
    {
        // ctx.Connection e ctx.Transaction: a mesma transação dos eventos
        // grave a partir do estado do agregado: upsert, ou DELETE quando order.IsDeleted
    }
}

// reconstruir (projeção nova, corrigida ou perdida): uma transação por entidade
await services.GetRequiredService<IProjectionRebuilder<Order>>().RebuildAsync(ct);
```

A tabela da projeção é sua (criada por GMUD, como qualquer tabela). Grave sempre **a partir do estado do agregado**
(e não somando os eventos novos): assim a projeção é idempotente e a reconstrução funciona sem código extra.
Projeção **nunca** é usada para validar regra de negócio; a regra fica no agregado.

| | Inline (`Project`, disponível) | Em segundo plano (`ProjectAsync`, v1) |
|---|---|---|
| Atualização | na mesma transação | segundos depois |
| Abrange | uma entidade por vez | qualquer conjunto de entidades e eventos |
| Custo | aumenta o tempo do comando | não afeta o comando |
| Reconstrução | `IProjectionRebuilder` | sim |

Ainda não implementado: `ProjectState<TState>(tabela)` (tabela de leitura criada pela biblioteca) e `ProjectAsync`.

### 2.5 Exclusão

Em Event Sourcing nada é apagado: a exclusão é um evento (`Kind = Deleted`). `GetAsync` passa a responder 404, a
projeção deixa de mostrar o registro, e o agregado excluído só aceita um evento de restauração (`Kind = Restored`);
qualquer outro vira `StreamNotFoundException`. O histórico completo continua disponível, inclusive em
`GetDeletedAsync`.

### 2.6 Com os eventos em outro banco

Funciona igual (`UseSeparateMySqlEventLog`): os eventos vão para a outbox na transação e chegam ao outro banco em
segundos. A diferença para o Histórico de eventos: aqui **o estado vem dos eventos**, então **gravar e ler o agregado
dependem do banco dos eventos estar no ar** (a biblioteca lê o log mais o que ainda está na outbox). No Histórico de
eventos, só a leitura do histórico depende dele.

### 2.7 Diferença para o modo Histórico de eventos

| | Histórico de eventos (`AddEventJournal`) | Event Sourcing (`AddEventSourced`) |
|---|---|---|
| Fonte da verdade do estado | a sua tabela | os eventos |
| Quem grava o estado | o seu sistema (`RecordAsync` ao lado) | a biblioteca (eventos + projeções) |
| Regras de negócio | no seu código, onde já estão | no agregado (`Raise` / `When`) |
| O evento guarda | intenção + cópia da linha | só a intenção (o estado é recalculado) |
| Estado numa versão antiga | da cópia da linha | reaplicando os eventos até a versão |
| Concorrência | versão em `es_streams` + a do seu sistema | versão em `es_streams` (`expectedVersion`) |
| Exclusão | DELETE físico na tabela + evento | só o evento |
| Mudanças feitas direto no banco | detectadas (reconciliação, `SyncAsync`) | não existem |
| Restauração | `RestoreRowAsync` recria a linha | um evento `Kind = Restored` |
| Com os eventos em outro banco | gravar não depende dele | gravar e ler dependem dele |

---

## 3. Modo Histórico de eventos

A tabela continua sendo a verdade do estado e **não muda de estrutura**. A biblioteca grava, ao lado dela, um
evento para cada mudança, com intenção, autor, motivo e o estado depois da mudança.

### 3.1 O que a biblioteca cria no seu banco

Só tabelas novas, com prefixo `es_` (o script vem pronto para a GMUD, seção 5). **Cada banco recebe só as tabelas do
papel dele**: nenhuma tabela fica vazia sem uso.

| Tabela | Para quê | Por que fica nesse banco |
|---|---|---|
| `es_streams` | controle por registro: versão atual, situação, impressão digital e cópia da linha | é gravada **na mesma transação** da sua tabela (conflito de versão, restauração de excluídos, detecção do legado) |
| `es_settings` | marcadores internos (ex.: carga inicial concluída) | acompanha o controle |
| `es_events` | os eventos (o histórico) | no banco do histórico: o mesmo da tabela (padrão) ou outro (seção 3.8) |
| `es_outbox` | eventos a caminho do outro banco | só quando o histórico fica em outro banco: é o que garante, na mesma transação, que nenhum evento se perde |
| `es_schema_history` | versão e partes do schema aplicadas | em todo banco que tem tabelas `es_*` |

| Onde | Tabelas `es_*` |
|---|---|
| Mesmo banco (padrão) | `es_streams`, `es_settings`, `es_events`, `es_schema_history` |
| Outro banco: banco da tabela | `es_streams`, `es_settings`, `es_outbox`, `es_schema_history` |
| Outro banco: banco do histórico | `es_events`, `es_schema_history` |

A sua tabela (`payments`) só recebe `SELECT`, e `INSERT`/`UPDATE`/`DELETE` apenas no estilo A.

### 3.2 Configuração

```csharp
es.AddEventJournal<PaymentState, Guid>("payment", j => j
    .PartitionBy(p => p.CustomerId)
    .Table("payments", t => t
        .Key(x => x.PaymentId, "payment_id")                 // PK GUID com índice, ou AUTO_INCREMENT
        .Column(x => x.CustomerId, "customer_id")
        .Column(x => x.Amount, "amount")
        .Column(x => x.Currency, "currency")
        .Column(x => x.PaymentDate, "payment_date")
        .Column(x => x.Method, "method", ColumnConverter.EnumAsString)
        .Column(x => x.Description, "description")
        .OnDelete(DeleteMode.Physical))                       // ou .Logical("deleted_at", "deleted_by")
    .DetectExternalChanges(every: TimeSpan.FromMinutes(1))); // reconciliação com o legado
```

- **Colunas não mapeadas** (como `cost_center`) não entram no histórico de campos, mas são preservadas na cópia
  da linha e voltam ao restaurar.
- No startup, a biblioteca valida a tabela (colunas, tipos, chave) **sem alterar nada**. Coluna `NOT NULL` não mapeada e sem
  default derruba o startup, porque a restauração não conseguiria recriar a linha; resolva com `.DefaultFor("coluna", valor)`.

#### Várias tabelas

Cada tabela ganha o seu `AddEventJournal`, com o seu tipo de estado, as suas colunas e os seus eventos. Todas usam as
mesmas tabelas `es_*`, separadas pela coluna `stream_type` (o nome que você dá a cada uma):

```csharp
services.AddEventSourcing(es => es
    .UseMarraiaMySql()
    .AddEventTypesFromAssemblyContaining<PaymentRegistered>()
    .AddEventJournal<PaymentState, Guid>("payment", j => j            // PK GUID
        .Table("payments", t => t.Key(x => x.PaymentId, "payment_id") /* ... */)
        .PartitionBy(x => x.CustomerId))
    .AddEventJournal<InvoiceState, long>("invoice", j => j            // PK BIGINT AUTO_INCREMENT
        .Table("invoices", t => t.Key(x => x.InvoiceId, "invoice_id") /* ... */)
        .PartitionBy(x => x.CustomerId)));
```

- No código, cada tabela tem o seu `IEventJournal<TState, TKey>` e o seu `IEventHistory<TState, TKey>`.
- **Uma transação pode registrar eventos de várias tabelas** (ex.: emitir a fatura e alterar o pagamento), e todos
  são confirmados juntos.
- **Chave AUTO_INCREMENT:** grave a linha, leia o id (`LAST_INSERT_ID()` ou o retorno do seu repositório) e chame
  `RecordAsync(id, ...)` na mesma transação. Ao restaurar, a linha volta com o mesmo id, e o contador não reaproveita
  o id.
- Carga inicial, reconciliação com o legado, outbox e escolha de banco valem para todas as tabelas.
- **Não podem se repetir entre journals**: o nome (stream type), a tabela e o tipo de estado. A configuração recusa na
  hora. O nome fica gravado em todos os eventos: **nunca mude depois de gravar**.

### 3.3 Estilo B: o seu repositório + `RecordAsync` (recomendado para sistemas existentes)

O sistema continua gravando a tabela como sempre. A única mudança é **registrar o evento dentro da mesma transação**.

```csharp
public sealed class AmendPaymentHandler(
    IUnitOfWork unitOfWork,                          // Marraia.MySql, como hoje
    IPaymentRepository paymentRepository,            // seu repositório, como hoje
    IEventJournal<PaymentState, Guid> journal)       // Marraia.EventSourcing
{
    public async Task Handle(AmendPayment cmd, CancellationToken ct)
    {
        using var uow = unitOfWork.BeginTransaction();

        await paymentRepository.UpdateAsync(cmd.PaymentId, cmd.Amount, cmd.Description);
        await journal.RecordAsync(cmd.PaymentId, new PaymentAmended(cmd.Reason), cancellationToken: ct);

        uow.Commit();                                // tabela + evento: tudo ou nada
    }
}
```

Você passa **só o evento**. Dentro da mesma transação, a biblioteca:
1. trava o registro de controle da entidade (`es_streams`), garantindo a ordem dos eventos;
2. lê a linha da tabela, já com a sua alteração (mesma conexão);
3. monta o estado depois da mudança, a cópia da linha e a impressão digital;
4. grava o evento com a próxima versão.

**As regras de cada operação:**

| Operação | Ordem dentro da transação |
|---|---|
| Inclusão | `INSERT` → `RecordAsync(id, new PaymentRegistered(...))`. Com `AUTO_INCREMENT`, use o id que o seu repositório recebeu |
| Alteração | `UPDATE` → `RecordAsync(id, new PaymentAmended(motivo))` |
| Exclusão | **`RecordAsync(id, new PaymentDeleted(motivo))` → `DELETE`**. O evento vem **antes**, porque a biblioteca precisa ler a linha para guardar a cópia; depois do DELETE ela não existe mais (a biblioteca recusa e avisa) |
| Restauração | `var row = await journal.GetLastRowAsync(id)` → seu `INSERT` com esses dados → `RecordAsync(id, new PaymentRestored(motivo))`. Ou, para recriar a linha idêntica, `journal.RestoreRowAsync(id, new PaymentRestored(motivo))` |

**Três regras que garantem o histórico:**

1. **`RecordAsync` sempre dentro da transação, antes do `Commit`.** Depois do commit é *dual write*: a tabela muda,
   o evento pode falhar e a mudança some do histórico. Sem transação aberta, a biblioteca **recusa** (padrão).
2. **Toda gravação na tabela precisa de um `RecordAsync`.** O que escapar será pego pela reconciliação como
   "alterado fora do sistema", mas sem o motivo e com a hora da detecção.
3. **A concorrência entre usuários continua sendo do seu sistema.** A biblioteca só garante a ordem dos eventos.

**Mudança do legado logo antes da sua.** Se outro processo alterou a linha e o seu sistema alterar de novo antes da
reconciliação, as duas mudanças viram um só evento. Para separar, chame antes de alterar (opcional):

```csharp
await journal.SyncAsync(cmd.PaymentId, ct);   // registra antes a mudança externa, se houver
```

### 3.4 Estilo A: o repositório da biblioteca

Para quem quer as regras num agregado, sem escrever o SQL da tabela:

```csharp
es.AddEventJournal<PaymentState, Guid>("payment", j => j
    .Table("payments", t => { /* mesmo mapeamento */ })
    .WithAggregate<Payment>());                     // habilita IAggregateRepository<Payment, Guid>

await payments.UpdateAsync(id, p => p.Amend(details, reason), ExpectedVersion.Exact(v), ct);
```

Aqui a biblioteca grava a tabela (só as colunas mapeadas) e o evento, na mesma transação. Antes do comando, ela
registra qualquer mudança feita por fora e, se você estava editando a versão antiga, responde **409**. É o que a POC
faz hoje. O agregado precisa implementar `ITrackExternalChanges<PaymentState>` para dizer quais eventos representam
mudanças feitas por fora.

### 3.5 Mudanças feitas direto no banco

Processos que gravam a tabela sem passar pela biblioteca são detectados pela **impressão digital** de cada linha:

| O que o legado fez | Evento registrado (definido por você) |
|---|---|
| alterou uma linha | `PaymentChangedOutsideSystem` |
| apagou uma linha | `PaymentDeletedOutsideSystem` |
| incluiu uma linha | `PaymentRegisteredOutsideSystem` |
| incluiu uma linha com o id de um registro **excluído** | `es-row-id-reused` (interno: o id foi reutilizado por outra entidade) |

Esses eventos saem com `source = legacy` e autor `legacy-system`. Limites: alterações dentro do mesmo intervalo
viram uma só, a hora é a da detecção, e não há motivo.

**Cada alteração física do legado, com a hora real (Google Datastream): fora da biblioteca.** Se o negócio precisar
desse detalhe, ele vem de um processo à parte, **Cloud SQL → Datastream → BigQuery**, com views de versões, comparação
e exclusões, mantido por quem cuida dos dados no GCP. A biblioteca não depende do Google e continua com o histórico
de intenção (`RecordAsync`) e a reconciliação. Nenhuma captura pelo binlog traz **quem** nem **por quê** do legado:
para isso, o legado precisa passar pelo sistema. Veja o [ADR-0006](adr/0006-datastream-fora-da-biblioteca.md).

**Como a reconciliação roda** ([ADR-0005](adr/0005-reconciliacao-passada-completa.md)):

- **Passada completa a cada ciclo:** a tabela inteira é verificada e todas as mudanças são registradas no mesmo ciclo,
  lendo em blocos pela chave (`batchSize`, padrão 5.000 linhas por consulta). A comparação é feita no banco, usando
  índice, inclusive com chave numérica.
- **Uma instância por vez, por tabela** (trava no banco): réplicas da aplicação não repetem a mesma varredura.
- **Gravação em lotes** de 100 linhas por transação, em até 4 conexões; **tabelas em paralelo** no mesmo ciclo.
- **Custo de referência** (MySQL 8.4 no Docker Desktop): 1 milhão de linhas ≈ 14 s por passada sem mudanças; 12 mil
  mudanças registradas em ≈ 1 minuto. Escolha o intervalo de cada tabela bem acima da duração da passada:

```csharp
.DetectExternalChanges(every: TimeSpan.FromMinutes(1))          // tabela pequena
.DetectExternalChanges(every: TimeSpan.FromHours(1))            // tabela de milhões de linhas
```

**Id reutilizado não é restauração.** Se uma linha aparece com o id de um registro excluído (TRUNCATE, backup
restaurado, contador `AUTO_INCREMENT` reposto), é **outra entidade**. A biblioteca abre um **novo ciclo de vida** no
mesmo histórico: o registro novo é comparado com o vazio, não com o excluído. A aplicação faz o mesmo ao chamar
`RecordAsync` com um evento `Kind = Created` num id excluído. Para trazer de volta a **mesma** entidade, use
`Kind = Restored` ou `RestoreRowAsync`.

**Recarga em massa com ids novos** (apagar tudo e reinserir) gera outro registro e outro histórico, de propósito. A
recomendação é o processo virar upsert. Na v1 virá uma chave de negócio opcional para **ligar** os históricos. Veja o
[ADR-0003](adr/0003-exclusao-restauracao-e-id-reutilizado.md).

### 3.6 Carga inicial

As linhas que já existem quando a biblioteca entra em produção não têm histórico. Antes do go-live:

```csharp
await baseline.ImportAsync<PaymentState>(ct);   // um evento Imported por linha; idempotente e retomável
```

O startup recusa subir o modo Histórico de eventos sem a carga inicial concluída.

### 3.7 Quando é melhor usar o modo Event Sourcing

O Histórico de eventos não reconstrói a tabela a partir dos eventos, e um `RecordAsync` esquecido só é percebido pela
reconciliação. Quando **todas** as gravações de uma entidade passarem pela biblioteca, ela pode evoluir **sem migrar
eventos**:

1. estilo B → estilo A (`.WithAggregate<Payment>()`);
2. desligar o legado → `.TrustNoExternalWriters()` (sem reconciliação);
3. Event Sourcing: a tabela vira uma projeção reconstruível.

### 3.8 Onde ficam os eventos: mesmo banco ou outro banco

É uma decisão de quem implementa, **por configuração**. O código da aplicação (`RecordAsync`, `SyncAsync`,
`RestoreRowAsync`, consultas de histórico) é **o mesmo** nas duas opções.

**Mesmo banco (padrão).** Não precisa configurar nada: `es_events` fica no banco da sua tabela e o evento é gravado na
**mesma transação** que a tabela.

```csharp
services.AddEventSourcing(es => es
    .UseMarraiaMySql()
    .AddEventJournal<PaymentState, Guid>("payment", j => ...));
```

**Outro banco.** Uma linha a mais:

```csharp
services.AddEventSourcing(es => es
    .UseMarraiaMySql()                                       // banco da tabela: controle (es_streams) e outbox (es_outbox)
    .UseSeparateMySqlEventLog(eventStoreConnectionString)    // banco do histórico: es_events
    .AddEventJournal<PaymentState, Guid>("payment", j => ...));
```

Como funciona:

1. Na sua transação, a biblioteca grava o controle (`es_streams`: versão, impressão digital e cópia da linha) e o evento
   na **outbox** (`es_outbox`), no banco da tabela. Tudo ou nada, como no modo mesmo banco.
2. Um worker da biblioteca (`OutboxDeliveryWorker`) leva os eventos para `es_events` no outro banco a cada segundo,
   **em lotes** (até 200 por transação; com fila, emenda um lote no outro sem esperar), **em ordem**, **sem duplicar**
   (entrega repetida é ignorada pelo `event_id`) e com **reenvio** se o outro banco estiver fora. Se um lote falha, ele
   repete evento a evento e para exatamente no evento com problema.
   Com várias instâncias da aplicação, só uma entrega por vez (trava no banco da tabela).
3. As consultas de histórico juntam o que já está no outro banco com o que ainda está na outbox: **quem acabou de gravar
   já vê** o próprio evento.
4. Evento entregue **sai da outbox na hora** (um `DELETE` pela chave, por lote): a outbox fica do tamanho da fila e não
   pesa no banco da tabela. O histórico completo já está em `es_events`.

**Vazão medida** (MySQL 8.4 no Docker Desktop, Windows): **cerca de 2.000 eventos por segundo** (20 mil em ~10 s).
Entregando um evento por vez eram ~66 por segundo. Em produção, meça no seu ambiente: o limite costuma ser a
latência de gravação dos dois bancos.

| | Mesmo banco (padrão) | Outro banco |
|---|---|---|
| Configuração | nada | `UseSeparateMySqlEventLog(connectionString)` |
| Evento e tabela | mesma transação | mesma transação (evento na outbox) |
| Histórico no banco do histórico | na hora | em ~1 segundo (as consultas já incluem a outbox) |
| Peso no banco da tabela | todos os eventos, para sempre | só o controle e a outbox (limpa depois da entrega) |
| Se o banco do histórico cair | — | a aplicação **continua gravando**; os eventos esperam na outbox; **ler** o histórico falha até ele voltar |
| Restaurar um excluído | funciona | funciona (a cópia da linha está no controle, no banco da tabela) |
| Peças a mais | nenhuma | worker de entrega, monitoramento do atraso |
| Quando usar | a maioria dos sistemas | volume alto, banco da tabela sobrecarregado, histórico com outra retenção |

**Monitoramento.** `IEventLogStatus.GetAsync()` devolve quantos eventos estão na outbox, desde quando e o último erro.
Use num health check ou num alerta (ex.: pendentes há mais de 5 minutos).

```csharp
app.MapGet("/health/event-store", async (IEventLogStatus status) =>
{
    var s = await status.GetAsync();
    return s.OldestPendingAt < DateTimeOffset.UtcNow.AddMinutes(-5) ? Results.Problem(s.LastError) : Results.Ok(s);
});
```

**Opções** (`UseSeparateMySqlEventLog(cs, o => ...)`): `PollInterval` (1 s), `BatchSize` (200),
`RetainDelivered` (zero: apaga na entrega; maior que zero mantém o entregue marcado em `delivered_at` por esse tempo,
só para diagnóstico, com cerca de 2x mais escrita e binlog no banco da tabela), `MaxRetryDelay` (30 s).

**Trocar de modo depois.** Do mesmo banco para outro banco: copie `es_events` para o banco novo e esvazie a tabela antiga
**antes**; se o banco da tabela ainda tiver eventos, a aplicação **não sobe** (para o histórico antigo não sumir das
consultas). O banco da tabela passa a precisar de `es_outbox`: gere o script com
`GenerateScript(fromVersion: 1, parts: SchemaParts.StateDatabase, appliedParts: SchemaParts.SameDatabase)` (seção 5).
Depois de copiar os eventos, `es_events` pode ser removida do banco da tabela.

**Hoje:** o banco do histórico precisa ser do mesmo tipo do banco da tabela (MySQL → MySQL). Mongo e Postgres como
banco do histórico entram com os providers deles, pela mesma interface (`IEventLog`):

| Tabela | Histórico | Disponível |
|---|---|---|
| MySQL | MySQL, mesmo banco | ✅ |
| MySQL | MySQL, outro banco (outbox) | ✅ |
| MySQL | Mongo, Postgres (outbox) | v1/v2 |
| Mongo | Mongo | v2 |

---

## 4. Histórico, comparação e auditoria (os dois modos)

```csharp
var history = await histories.GetAsync<PaymentState, Guid>("payment", paymentId, ct);

history.Entries;        // versão, tipo, origem, quando, quem, motivo e campos alterados (de → para)
history.AtVersion(3);   // o estado como estava na versão 3
history.Diff(2, 5);     // o que mudou entre duas versões quaisquer

var audit   = await audits.ByPartitionAsync("payment", customerId, from, to, ct);  // tudo de um cliente
var deleted = await audits.DeletedAsync("payment", customerId, ct);                // excluídos, com a última versão
```

Cada versão e cada linha do histórico têm `Lifecycle` (começa em 1). Ele sobe quando o id de um registro excluído é
reutilizado por outra entidade. Versões de ciclos diferentes são entidades diferentes: confira `Lifecycle` antes de
mostrar uma comparação entre elas como "alteração".

Os nomes dos campos no histórico vêm da coluna mapeada ou de `[AuditName("valor")]`; `[AuditIgnore]` esconde um campo.

Com o pacote `Marraia.EventSourcing.AspNetCore`, os endpoints prontos:

```csharp
app.MapHistoryEndpoints<PaymentState, Guid>("payment", "/payments");   // /payments/{id}/history, /compare, ?version=
```

---

## 5. Banco de dados e GMUD

- Em produção a biblioteca **nunca cria tabelas**: ela valida no startup e falha se faltar algo.
- O script para a GMUD é gerado pela própria biblioteca, **um por banco**, conforme o papel dele (`SchemaParts`):

```csharp
// Eventos no mesmo banco da tabela (padrão)
File.WriteAllText("gmud-event-store.sql", MySqlEventStoreSchema.GenerateScript(fromVersion: 0));

// Eventos em outro banco: um script para cada banco
File.WriteAllText("gmud-banco-da-tabela.sql",    MySqlEventStoreSchema.GenerateScript(0, SchemaParts.StateDatabase));
File.WriteAllText("gmud-banco-do-historico.sql", MySqlEventStoreSchema.GenerateScript(0, SchemaParts.EventLogDatabase));
```

- `fromVersion` é a versão já aplicada no banco: com ela, o script é incremental. `es_schema_history` guarda a versão e
  as partes aplicadas; se faltar alguma (ex.: trocou de modo), o startup diz exatamente qual script gerar.
- `es_checkpoints` (projeções) e `es_subject_keys` (LGPD) entram em scripts futuros, junto com as funcionalidades que
  as usam ([ADR-0004](adr/0004-schema-por-papel-do-banco.md)).

- As tabelas `es_events` já nascem com chaves compatíveis com **particionamento por entidade**. Para volume grande, o
  script gerado pode incluir `PARTITION BY KEY(stream_id)` sem mudar as chaves.
- Usuário do banco: a biblioteca precisa de `SELECT, INSERT, UPDATE, DELETE` nas tabelas `es_*` e, no Histórico de eventos,
  de `SELECT` na sua tabela (mais `INSERT, UPDATE, DELETE` no estilo A). `es_events` só recebe `INSERT`.

## 6. Usando com Marraia.MySql

Com o pacote ponte `Marraia.EventSourcing.MarraiaMySql`, a biblioteca usa a sua `IDbConnectionFactory` e entra na
transação aberta pelo `IUnitOfWork`:

```csharp
builder.Services.AddMySql(connectionString);                       // Marraia.MySql, como hoje
builder.Services.AddEventSourcing(es => es
    .UseMySql(mysql => mysql.UseMarraiaMySql())                    // conexão e transação do Marraia.MySql
    .AddEventTypesFromAssemblyContaining<PaymentAmended>()
    .AddEventJournal<PaymentState, Guid>("payment", j => j.Table("payments", t => { /* ... */ })));
```

- Funciona com o driver atual do Marraia.MySql (MySql.Data) e com o MySqlConnector.
- O modo singleton (obsoleto) do Marraia.MySql é recusado no startup: ele compartilharia a transação entre requisições.
- O formato de GUID (texto ou binário) é lido da configuração do Marraia.MySql, para a chave bater com a da tabela.

## 7. Testes

```csharp
// Event Sourcing: regra do agregado, sem banco
AggregateSpec<Invoice>
    .Given(new InvoiceIssued(id, customerId, 100m))
    .When(i => i.Cancel("duplicada"))
    .Then(new InvoiceCancelled("duplicada"));

// Histórico de eventos: mapeamento contra um MySQL real (Testcontainers)
await StateTableSpec<PaymentState>.VerifyAsync(connectionString, "payments", mapping);
```
