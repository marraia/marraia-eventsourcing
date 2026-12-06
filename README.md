# Marraia.EventSourcing

Biblioteca .NET para **Event Sourcing** e **Histórico de eventos**, para qualquer domínio.

> **Estado: MVP em andamento.** Pronto e testado: modo Histórico de eventos (estilo B), **modo Event Sourcing**
> (agregado, repositório, projeções inline), ponte `Marraia.MySql`, histórico/diff/auditoria, reconciliação, carga
> inicial e **eventos no mesmo banco ou em outro banco (outbox)**.
> Ainda não há pacote publicado; a [POC](https://github.com/marraia/poc-eventsourcing-library) usa a biblioteca como submódulo.

## Dois modos, o mesmo núcleo

Nunca trabalhou com Event Sourcing? Leia primeiro os **[Conceitos](docs/conceitos.md)**: partem de um sistema comum e
mostram, com o mesmo exemplo, o que cada modo grava e por quê.

| | **Event Sourcing** | **Histórico de eventos** |
|---|---|---|
| Para quê | entidade nova | entidade que **já tem uma tabela** da qual outros processos dependem |
| Fonte da verdade do estado | os eventos | a tabela (que **não muda de estrutura**) |
| Como o sistema grava | `repository.UpdateAsync(id, agg => agg.Comando(...))` | o seu repositório, como hoje, + `journal.RecordAsync(id, evento)` na mesma transação |
| Histórico, comparação de versões, viagem no tempo, auditoria | sim | sim |

```csharp
// Histórico de eventos com Marraia.MySql: o sistema continua igual, com uma linha a mais
using var uow = unitOfWork.BeginTransaction();
await paymentRepository.UpdateAsync(payment);
await journal.RecordAsync(payment.Id, new PaymentAmended(Reason: "valor corrigido"));
uow.Commit();   // tabela + evento: tudo ou nada
```

**Onde ficam os eventos é decisão de configuração.** Por padrão, no mesmo banco da tabela, na mesma transação.
Com uma linha, em outro banco: a biblioteca grava numa outbox na sua transação e entrega em ~1 segundo.

```csharp
es.UseMarraiaMySql()
  .UseSeparateMySqlEventLog(eventStoreConnectionString)   // opcional: sem esta linha, tudo no mesmo banco
```

📖 **[Conceitos: o que é Event Sourcing e a diferença entre os dois modos](docs/conceitos.md)** ([HTML](docs/conceitos.html)) · **[Como usar cada modo](docs/como-usar.md)** (com passo a passo do Histórico de eventos e do Event Sourcing puro) ([HTML](docs/como-usar.html)) · **[ADR-0001](docs/adr/0001-dois-modos-sobre-o-mesmo-nucleo.md)** · **[ADR-0002](docs/adr/0002-eventos-no-mesmo-banco-ou-em-outro.md)** · **[ADR-0003](docs/adr/0003-exclusao-restauracao-e-id-reutilizado.md)** · **[ADR-0004](docs/adr/0004-schema-por-papel-do-banco.md)** · **[ADR-0005](docs/adr/0005-reconciliacao-passada-completa.md)** · **[ADR-0006](docs/adr/0006-datastream-fora-da-biblioteca.md)**

## Pacotes (planejados)

| Pacote | Conteúdo |
|---|---|
| `Marraia.EventSourcing.Abstractions` | contratos: eventos, `[EventType]`, agregado, repositório (o domínio referencia só este) |
| `Marraia.EventSourcing` | núcleo: serialização congelada, repositório, metadados, histórico, diff, auditoria |
| `Marraia.EventSourcing.Relational` | base relacional: modo Histórico de eventos, projeções, reconciliação, outbox |
| `Marraia.EventSourcing.MySql` | provider MySQL (MySqlConnector ou MySql.Data) e schema versionado |
| `Marraia.EventSourcing.MarraiaMySql` | ponte com `Marraia.MySql`: usa a conexão e a transação do seu `IUnitOfWork` |
| `Marraia.EventSourcing.AspNetCore` | autor e correlação pelo `HttpContext`, 409 em conflito, endpoints de histórico |
| `Marraia.EventSourcing.Testing` | Given/When/Then e store em memória |

Postgres (com ponte para `Marraia.Postgres`) na v1; Mongo (com ponte para `Marraia.MongoDb`) na v2.

## Roadmap

| Fase | Conteúdo |
|---|---|
| **Fase 0** ✅ | repositório, CI, versões centralizadas, formato JSON congelado (testes golden), schema MySQL versionado e pronto para particionamento |
| **MVP** (em andamento) | ✅ estilo B + ponte `Marraia.MySql`, histórico/diff/auditoria, reconciliação, carga inicial; ✅ eventos em outro banco MySQL (outbox, antecipado da v1); ✅ modo Event Sourcing (agregado, repositório, projeções inline e reconstrução); falta: estilo A, `ProjectState`. Escopo completo: MySQL: os dois modos, estilo B (`RecordAsync`) com ponte `Marraia.MySql`, histórico/diff/auditoria, reconciliação, carga inicial, script para GMUD; a POC passa a usar a biblioteca |
| **v1** | histórico em Postgres/Mongo (outbox), projeções em segundo plano, Postgres, dados pessoais (crypto-shredding), RabbitMQ, NuGet |
| **v2** | Mongo, Pub/Sub, arquivamento (Google Datastream fica fora da biblioteca: [ADR-0006](docs/adr/0006-datastream-fora-da-biblioteca.md)) |

## Desenvolvimento

```bash
dotnet test Marraia.EventSourcing.slnx   # testes de MySQL usam Docker (Testcontainers, mysql:8.0)
```

Princípios: o **formato gravado é um contrato** (testes golden em `EventJsonTests`); o **schema SQL versionado é a fonte única**
(`src/Marraia.EventSourcing.MySql/Schema/Scripts`); em produção a biblioteca **nunca cria tabelas**, só valida e gera o script para GMUD.

## Licença

[MIT](LICENSE)
