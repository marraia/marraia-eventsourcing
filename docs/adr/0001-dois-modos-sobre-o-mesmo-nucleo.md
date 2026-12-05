# ADR-0001: Dois modos (Event Sourcing e Histórico de eventos) sobre o mesmo núcleo

- **Status:** aceito
- **Data:** 2026-12-05

## Contexto

- Há entidades cujo estado vive em tabelas existentes, das quais vários processos dependem. Essas tabelas **não podem mudar
  de estrutura**, usam **DELETE físico** e são alteradas diretamente por processos legados. Triggers exigem GMUD e estão fora;
  Debezium e Kafka também.
- Há também entidades novas, que podem nascer com Event Sourcing puro.
- Produção em Google Cloud SQL (MySQL), com RabbitMQ e possivelmente Pub/Sub. Haverá sistemas em Postgres e em Mongo e
  sistemas de **alto volume**. Eventos podem conter dados pessoais (LGPD).
- O autor já mantém `Marraia.MySql`, `Marraia.Postgres` e `Marraia.MongoDb` (acesso a dados com Dapper e Unit of Work), usados
  por aplicações existentes.
- A POC [poc-eventsourcing](https://github.com/marraia/poc-eventsourcing) (branch `feature/mysql-read-model`) provou em MySQL:
  eventos e tabela existente na mesma transação, cópia da linha para restaurar após DELETE físico, impressão digital para detectar
  o legado, reconciliação, carga inicial e histórico/diff/auditoria por replay.
- Marten (só Postgres), KurrentDB (servidor separado) e Eventuous não cobrem MySQL nem o cenário de tabela existente.

## Decisão

1. Biblioteca genérica `Marraia.EventSourcing.*`, `net10.0`, MIT, NuGet.org, em repositório próprio. **Família separada** dos pacotes
   `Marraia.MySql`/`Postgres`/`MongoDb`, que continuam como estão.
2. **Dois modos de primeira classe sobre o mesmo núcleo**, nomeados pelo que são:
   - **Event Sourcing** (`AddEventSourced`): os eventos são a fonte da verdade; estado por projeções reconstruíveis.
   - **Histórico de eventos** (`AddEventJournal`): a tabela existente é a fonte da verdade do estado; os eventos, do histórico.
     Não é Event Sourcing estrito, e a documentação diz isso. Dois estilos:
     - **B (principal):** o sistema grava a tabela com o próprio repositório e chama `RecordAsync(id, evento)` na mesma transação;
     - **A:** o repositório da biblioteca grava a tabela e o evento a partir de um agregado.
3. Núcleo comum: eventos com nome estável (`[EventType]`), envelope e metadados automáticos, concorrência otimista, histórico,
   comparação, viagem no tempo e auditoria, projeções, outbox.
4. **Controle de escrita** (`es_streams`, `es_outbox`) sempre no banco do estado; **log de eventos** (`es_events`) no mesmo banco
   (mesma transação) ou em outro (entregue pela outbox em segundos). Nunca *dual write*.
5. Pacote ponte **`Marraia.EventSourcing.MarraiaMySql`** para usar a conexão e a transação do `IUnitOfWork` do `Marraia.MySql`;
   o provider MySQL funciona com MySqlConnector (padrão) e MySql.Data. Pontes para `Marraia.Postgres` (v1) e `Marraia.MongoDb` (v2).
6. Formato gravado congelado (JSON com `decimal` sem perda e instantes UTC em microssegundos), schema SQL versionado, script gerado
   para GMUD, validação no startup, tabelas prontas para particionamento por entidade.
7. Chaves das tabelas existentes: GUID com índice ou `AUTO_INCREMENT`.
8. Dados pessoais: `[PersonalData]`/`[DataSubject]` e `es_subject_keys` no formato desde o MVP; crypto-shredding na v1. (Atualização: a tabela `es_subject_keys` entra só com o crypto-shredding; ver [ADR-0004](0004-schema-por-papel-do-banco.md).)

## Alternativas consideradas

- **Marten para tudo:** sem MySQL e sem tabela existente.
- **KurrentDB:** sem transação com o banco do sistema; mais um servidor para operar.
- **Eventuous:** sem MySQL e sem cenário legado.
- **Event store dentro de `Marraia.MySql`:** misturaria responsabilidades, forçaria versão nova em pacotes com usuários e prenderia
  o event sourcing ao Dapper, ao MySql.Data e ao `netstandard2.1`.
- **Copiar a POC em cada sistema:** duplicação e divergência.
- **Duas bibliotecas, uma por modo:** núcleo duplicado e sem caminho de evolução entre os modos.

## Consequências

- (+) Um modelo único, com histórico e auditoria prontos para qualquer entidade.
- (+) Adoção incremental em sistemas existentes com uma chamada a mais (estilo B), sem mudar tabelas nem o acesso a dados.
- (+) Evolução Histórico de eventos → Event Sourcing sem migrar eventos.
- (−) No estilo B, um `RecordAsync` esquecido só é percebido pela reconciliação, sem motivo.
- (−) Custo de manutenção próprio e dependência de uma pessoa; mitigado por ADRs e testes de contrato obrigatórios.
- (−) Ordem global e projeções em segundo plano passam a ser responsabilidade nossa.
- (−) Para Postgres com projeções pesadas em segundo plano, o Marten continua melhor; a recomendação fica registrada.
