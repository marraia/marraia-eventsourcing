# Marraia.EventSourcing

Biblioteca .NET para **Event Sourcing** e **Histórico de eventos**, para qualquer domínio.

> **Estado: Fase 0** (estrutura, formato JSON congelado e schema MySQL). A API descrita no guia é a planejada para o MVP;
> ainda não há pacote publicado.

## Dois modos, o mesmo núcleo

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

📖 **[Como usar cada modo](docs/como-usar.md)** ([HTML](docs/como-usar.html)) · **[ADR-0001](docs/adr/0001-dois-modos-sobre-o-mesmo-nucleo.md)**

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
| **MVP** | MySQL: os dois modos, estilo B (`RecordAsync`) com ponte `Marraia.MySql`, histórico/diff/auditoria, reconciliação, carga inicial, script para GMUD; a POC passa a usar a biblioteca |
| **v1** | histórico em outro banco (outbox), projeções em segundo plano, Postgres, dados pessoais (crypto-shredding), RabbitMQ, NuGet |
| **v2** | Mongo, Google Datastream, Pub/Sub, arquivamento |

## Desenvolvimento

```bash
dotnet test Marraia.EventSourcing.slnx   # testes de MySQL usam Docker (Testcontainers, mysql:8.0)
```

Princípios: o **formato gravado é um contrato** (testes golden em `EventJsonTests`); o **schema SQL versionado é a fonte única**
(`src/Marraia.EventSourcing.MySql/Schema/Scripts`); em produção a biblioteca **nunca cria tabelas**, só valida e gera o script para GMUD.

## Licença

[MIT](LICENSE)
