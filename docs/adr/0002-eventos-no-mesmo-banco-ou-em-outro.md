# ADR-0002 — Eventos no mesmo banco ou em outro banco, por configuração

- **Status:** aceita
- **Data:** 2026-12-05
- **Relacionada:** [ADR-0001](0001-dois-modos-sobre-o-mesmo-nucleo.md)

## Contexto

No modo Histórico de eventos, a tabela existente é a fonte da verdade do estado e `es_events` é a do histórico.
O MVP gravava os dois no mesmo banco, na mesma transação. Alguns sistemas terão volume alto, e o banco da tabela
(Cloud SQL) é o principal da aplicação: guardar o histórico inteiro nele, para sempre, pode não ser aceitável.
O dono da biblioteca quer que **quem implementa escolha**, sem mudar o código da aplicação.

## Decisão

1. **Padrão: mesmo banco.** Nada a configurar; evento e tabela na mesma transação.
2. **Opção: outro banco**, com `UseSeparateMySqlEventLog(connectionString)` (ou `UseSeparateEventLog(fábrica)`):
   - no banco da tabela ficam o **controle** (`es_streams`) e a **outbox** (`es_outbox`), gravados na transação da aplicação;
   - o `OutboxDeliveryWorker` entrega em `es_events` no outro banco: **em ordem** (uma instância por vez, trava
     `GET_LOCK` no banco da tabela; para no primeiro erro), **idempotente** (unicidade por versão + conferência do
     `event_id`) e com **reenvio** com espera crescente;
   - as consultas de histórico **juntam log + outbox** (lê a outbox antes do log, para nada escapar entre as duas leituras);
   - `IEventLogStatus` expõe pendentes, atraso e último erro.
3. **A leitura e a escrita do log passam por `IEventLog`**, para Mongo e Postgres entrarem depois sem mudar o journal.
4. **O banco do log não segura a aplicação:** se estiver fora no startup, a aplicação sobe e avisa; os eventos esperam na outbox.
5. **Trocar de modo com eventos no banco da tabela é recusado no startup** (o histórico antigo sumiria das consultas).

## Consequências

- O código da aplicação é o mesmo nos dois modos; a POC escolhe por `EventStore:Mode`.
- No modo outro banco, o histórico chega ao banco dele em ~1 s; a tela não percebe, porque as consultas incluem a outbox.
- Ler o histórico depende do banco do log estar no ar (gravar não depende).
- Uma peça a mais para operar: o worker e o alerta de atraso da outbox.
- A ordem global (`position`) no banco do log segue a ordem de entrega; a ordem **por entidade** (versão) é garantida.
- Fora do escopo agora: copiar eventos entre modos (ferramenta de migração), log em Postgres/Mongo.

## Atualização (2026-12-05): vazão da entrega

Medição com 20 mil eventos na outbox: **~66 eventos/s** entregando um por vez. Cada evento fazia duas gravações
confirmadas: o `INSERT` no log e o `UPDATE` na outbox. Mudanças:

1. **Entrega em lote:** até `BatchSize` (200) eventos num único `INSERT` multi-linha, numa transação no log, e um único
   comando na outbox. Em qualquer erro, o lote é desfeito e repetido evento a evento: esse caminho é idempotente e para
   exatamente no evento com problema.
2. **Índice na ordem de leitura** (script `002`): `ix_es_outbox_pending (destination, delivered_at, id)`. Sem ele, o
   MySQL ordenava todos os pendentes a cada lote.
3. **Saída da fila na entrega** (validado com o arquiteto): `RetainDelivered` passou a ter padrão **zero**. O entregue
   é apagado na hora, num `DELETE ... WHERE id IN (...)` por lote, só depois do commit no log.
   - **Por que apagar e não marcar:** marcar e apagar depois escreve cada linha três vezes (INSERT, UPDATE e DELETE).
     Com `binlog_row_image=FULL` (padrão no Cloud SQL), o payload vai três vezes para o binlog do banco principal.
     A limpeza por faixa também pegava travas de intervalo que disputavam com os INSERTs da aplicação.
   - **O rastro não se perde:** o histórico já está em `es_events`.
   - **Corretude:** as leituras continuam corretas (outbox antes do log); queda entre o commit no log e o `DELETE` só
     causa reentrega, que é idempotente.
   - Os ids saem da fila **pela lista exata**, nunca por faixa: uma transação da aplicação com id menor pode ainda não
     estar confirmada quando o lote é lido.
   - `RetainDelivered > 0` continua disponível como modo de diagnóstico. Ao voltar para zero, as sobras marcadas são
     apagadas uma única vez.

**Resultado:** ~2.000 eventos/s no mesmo ambiente, cerca de 30x mais.

**Próximos passos** (não implementados):
- **Evento com defeito:** depois de N tentativas, bloquear só a entidade dele e seguir com as demais, com alerta. Hoje
  a entrega inteira para nele.
- **Paralelismo** por grupo de entidades (hash do `stream_id`), mantendo a ordem por entidade.
- **Coluna `recorded_at` em `es_events`,** para medir o atraso no próprio banco do log.
- **Métricas** OpenTelemetry: entregues/s, tamanho do lote, atraso e reentregas.

## Alternativas descartadas

- **Gravar nos dois bancos na mesma requisição (dual write):** sem transação entre bancos, uma falha no meio perde histórico.
- **Transação distribuída (XA):** pouco suportada nos drivers .NET, cara e frágil em nuvem.
- **CDC do banco da tabela para o log:** exigiria permissão de replicação/GMUD e não guarda a intenção (motivo, autor).
