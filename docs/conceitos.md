# Conceitos: Event Sourcing e Histórico de eventos

> Leia isto antes do [guia de uso](como-usar.md). Não precisa saber nada de Event Sourcing: o texto parte de um
> sistema comum (CRUD) e mostra, com o mesmo exemplo, o que muda em cada um dos dois modos da biblioteca.

## 1. O problema: o que um sistema comum esquece

Quase todo sistema guarda **só o estado atual** de cada registro. Veja um pagamento ao longo de um dia:

| Hora | O que aconteceu | O que fica na tabela `payments` |
|---|---|---|
| 09:00 | Maria inclui um pagamento de R$ 100,00 | `amount = 100.00` |
| 10:30 | Maria corrige para R$ 120,00 ("valor errado na nota") | `amount = 120.00` |
| 15:00 | João exclui o pagamento ("lançado em duplicidade") | *(a linha não existe mais)* |

No fim do dia, o banco não sabe responder:

- quanto o pagamento valia antes da correção;
- quem corrigiu, quando e por quê;
- que o pagamento existiu e foi excluído, por quem e por quê.

O `UPDATE` **sobrescreve** e o `DELETE` **apaga**. A informação não está escondida: ela deixou de existir.

## 2. A ideia: guardar o que aconteceu, não só como ficou

Pense num **extrato bancário**. O banco não guarda só "saldo: R$ 350,00". Ele guarda cada lançamento, e o saldo é a
soma deles. Se alguém perguntar "por que o saldo é esse?", o extrato responde. Um lançamento errado nunca é apagado:
entra um **estorno**, que é outro lançamento.

Um **evento** é isso: um fato de negócio que já aconteceu, escrito no passado, com quem, quando e por quê.

```
v1  PagamentoIncluído    R$ 100,00              por maria   09:00
v2  PagamentoCorrigido   R$ 120,00              por maria   10:30   motivo: "valor errado na nota"
v3  PagamentoExcluído                           por joao    15:00   motivo: "lançado em duplicidade"
```

Três características de um evento:

- **É imutável e só se acrescenta** (*append-only*): ninguém altera ou apaga um evento já gravado.
- **Tem uma versão** dentro do registro (v1, v2, v3). É isso que permite saber a ordem e detectar que duas pessoas
  tentaram alterar a mesma versão ao mesmo tempo.
- **Tem intenção de negócio**: `PagamentoCorrigido` com motivo diz muito mais que "a coluna amount mudou".

A pergunta que separa os dois modos da biblioteca é uma só:

> **Quem é a fonte da verdade do estado atual: os eventos ou a tabela?**

## 3. Event Sourcing: os eventos são a verdade

Em **Event Sourcing**, não existe uma tabela com o estado atual do pagamento. Existe só a lista de eventos. Para saber
como o pagamento está agora, a biblioteca **lê os eventos e os aplica em ordem**, um por um (isso se chama
*reconstruir* ou *reidratar*):

```
começa vazio
+ PagamentoIncluído(100)   → valor 100, ativo
+ PagamentoCorrigido(120)  → valor 120, ativo
+ PagamentoExcluído        → valor 120, excluído
= estado atual
```

As peças, com os nomes que você vai ver no código:

| Conceito | O que é | Na biblioteca |
|---|---|---|
| **Evento** | o fato, com os dados necessários para reconstruir o estado | um `record` com `[EventType("payment-amended")]` |
| **Agregado** | a classe que recebe um **comando**, valida as regras e, se estiver tudo certo, gera o evento | `AggregateRoot<TKey>`: o comando chama `Raise(evento)` e o `When(evento)` só aplica |
| **Stream** | a sequência de eventos de **um** registro (um pagamento, um pedido) | `stream_type` + `stream_id` em `es_events` |
| **Repositório** | carrega o agregado a partir dos eventos e grava os eventos novos, conferindo a versão | `IAggregateRepository<TAggregate, TKey>` |
| **Projeção** | uma tabela de leitura **derivada** dos eventos, para listar e filtrar rápido | `IRelationalInlineProjection<T>`; pode ser apagada e reconstruída |

O que isso dá:

- **O histórico não pode divergir do estado**, porque o estado é calculado a partir dele.
- **Viagem no tempo de graça**: "como estava na versão 2?" é só parar de aplicar eventos na v2.
- **Regras num lugar só** (o agregado), e nenhuma mudança acontece sem passar por elas.
- **Novas visões do passado**: uma projeção criada hoje pode ser preenchida com todos os eventos antigos.

O que isso custa:

- **Outra forma de modelar.** Você pensa em comandos e eventos, não em `UPDATE`. Exige prática.
- **Nada de corrigir com `UPDATE` no banco.** Um erro se corrige com outro evento (como o estorno).
- **Eventos são para sempre**, então mudar o formato de um evento exige cuidado (versionamento).
- **Só a aplicação grava.** Um processo que escreve direto numa tabela não faz sentido aqui: não há tabela de estado.
- **Listar e filtrar** dependem de projeções, porque consultar eventos diretamente não é eficiente.

## 4. Histórico de eventos: a tabela continua sendo a verdade

Muitos sistemas **já têm** a tabela `payments`, e outros processos (relatórios, integrações, rotinas noturnas) leem
e gravam nela. Trocar essa tabela por eventos seria uma mudança enorme. O modo **Histórico de eventos** resolve o
problema da seção 1 sem mexer nisso:

- a tabela `payments` **continua igual**, com o seu repositório, o seu `UPDATE` e o seu `DELETE`;
- em cada operação, o sistema também grava um **evento** ao lado, **na mesma transação** (`RecordAsync`);
- o evento guarda a intenção (tipo, quem, quando, motivo) **e uma cópia da linha** como ficou depois da mudança.

```
using var uow = unitOfWork.BeginTransaction();
await payments.UpdateAsync(id, 120m);                                  // como sempre
await journal.RecordAsync(id, new PaymentAmended("valor errado na nota"));  // a linha a mais
uow.Commit();                                                          // os dois, ou nenhum
```

A biblioteca também cobre o que acontece **fora** do sistema: se um processo legado alterar `payments` direto no
banco, ela percebe (reconciliação) e registra um evento "alterado fora do sistema". Assim o histórico não fica com
buracos, mesmo sem trigger.

**Isso não é Event Sourcing**, e tudo bem. O nome técnico é *event journal*: um histórico de eventos de domínio ao lado
do estado. Você ganha a resposta a todas as perguntas da seção 1, mas a tabela, e não os eventos, decide como o
pagamento está agora.

## 5. O mesmo exemplo nos três jeitos

O dia da seção 1 (inclui R$ 100, corrige para R$ 120, exclui), e o que fica gravado no fim:

| | CRUD comum | Histórico de eventos | Event Sourcing |
|---|---|---|---|
| Tabela `payments` | *(vazia: foi apagada)* | *(vazia: o `DELETE` físico continua)* | **não existe** |
| `es_events` | não existe | v1 incluído (cópia: 100), v2 corrigido + motivo (cópia: 120), v3 excluído + motivo | v1 incluído (100), v2 corrigido (120) + motivo, v3 excluído + motivo |
| O que o evento carrega | — | intenção **+ cópia da linha** | **só o fato** (os dados para reconstruir) |
| Estado atual vem de | a tabela | a tabela | os eventos (reaplicados) |
| Valor antes da correção | perdido | v1 do histórico | reaplicar até a v1 |
| Quem excluiu e por quê | perdido | v3 do histórico | v3 do histórico |
| Restaurar o excluído | impossível | recria a linha a partir da cópia | grava um evento "restaurado" |
| Alguém faz `UPDATE` direto no banco | ninguém fica sabendo | detectado: "fora do sistema" | não se aplica: não há tabela |

**Para quem consulta o histórico, os dois modos se comportam igual**: histórico com diff, viagem no tempo, comparação
entre versões, auditoria por cliente e lista de excluídos vêm do mesmo `IEventHistory<TState, TKey>`.

## 6. Lado a lado

| | **Histórico de eventos** | **Event Sourcing** |
|---|---|---|
| Fonte da verdade do estado | a tabela | os eventos |
| Fonte da verdade do histórico | os eventos | os eventos |
| Quando usar | a tabela **já existe** e outros processos dependem dela | entidade **nova**, ou que só a aplicação grava |
| O que muda no seu código | uma linha (`RecordAsync`) em cada comando | o modelo: comandos num agregado, sem `UPDATE` |
| Regras de negócio | onde já estão (handlers, serviços) | no agregado |
| Gravações por fora do sistema | detectadas e registradas | não existem |
| Risco principal | esquecer o `RecordAsync` (a reconciliação pega, mas sem motivo) | modelar mal os eventos (eles são para sempre) |
| Registro na biblioteca | `AddEventJournal<TState, TKey>(...)` | `AddEventSourced<TAggregate, TKey>(...)` |
| Exemplo na POC | pagamentos e faturas | pedidos |

Os dois podem **conviver na mesma aplicação**, cada entidade no seu modo, gravando nas mesmas tabelas `es_*`. E uma
entidade pode começar no Histórico de eventos e, quando o legado deixar de gravar na tabela, passar a Event Sourcing
**sem perder os eventos já gravados**.

## 7. Como escolher

```
A entidade já existe numa tabela que outros processos leem ou gravam?
├── sim → Histórico de eventos
│         (mantém tabela, repositório e processos; ganha o histórico completo)
└── não → as regras de negócio são ricas, e o "porquê" de cada mudança importa?
          ├── sim → Event Sourcing
          └── não → talvez nenhum dos dois: um CRUD com uma tabela de auditoria simples pode bastar
```

**Quando não usar nenhum:** cadastros simples, sem regra e sem necessidade de saber o passado (uma tabela de
configuração, uma lista de UFs). A biblioteca resolve "o que aconteceu e por quê"; se ninguém vai perguntar isso,
ela só acrescenta peças.

## 8. Dúvidas comuns

**Event Sourcing é só guardar um log?**
Não. Um log é uma cópia do que aconteceu, ao lado do dado, e pode divergir dele. Em Event Sourcing os eventos **são**
o dado. O modo Histórico de eventos fica no meio: é um log com intenção de negócio, gravado na mesma transação.

**É o mesmo que CDC, trigger ou tabela de auditoria?**
Não. Esses mecanismos registram que **uma coluna mudou**, sem saber o porquê, e quem aparece é o usuário do banco. Um
evento registra **o que o negócio fez** ("pagamento corrigido, motivo X, pela maria"). A biblioteca usa uma comparação
de linhas (reconciliação) só para não perder o que o legado grava por fora.

**Preciso de Kafka, RabbitMQ ou um banco especial?**
Não. Os eventos ficam em tabelas comuns do MySQL (`es_events`, `es_streams`), no mesmo banco ou em outro. Publicar
eventos para outros sistemas é outra necessidade, que pode vir depois.

**E se um evento foi gravado errado?**
Não se apaga nem se altera. Grava-se outro evento que corrige (como um estorno). O histórico mostra o erro e a
correção, que é exatamente o que uma auditoria quer ver.

**Reaplicar todos os eventos não fica lento?**
Para a maioria das entidades, que têm dezenas de eventos, não. Para listar e filtrar, use projeções. Entidades com
milhares de eventos podem precisar de *snapshots* (uma foto do estado de tempos em tempos), que ainda não estão na
biblioteca.

**E dados pessoais (LGPD), se os eventos são para sempre?**
É um ponto de projeto. A biblioteca está preparada para criptografar campos pessoais com uma chave por titular:
apagar a chave torna esses campos ilegíveis sem apagar os eventos (planejado para a v1).

## 9. Glossário

| Termo | Significado |
|---|---|
| **Evento** | fato de negócio que já aconteceu, imutável, no passado (`PaymentAmended`) |
| **Comando** | pedido para fazer algo, que pode ser recusado (`CorrigirPagamento`) |
| **Stream** | todos os eventos de um registro, em ordem de versão |
| **Versão** | posição do evento no stream; usada para detectar conflito (resposta 409) |
| **Agregado** | classe que valida comandos e gera eventos (Event Sourcing) |
| **Reidratar / reconstruir** | recriar o estado aplicando os eventos em ordem |
| **Projeção** | tabela de leitura calculada a partir dos eventos; pode ser refeita |
| **Journal (Histórico de eventos)** | eventos gravados ao lado de uma tabela que continua sendo a fonte do estado |
| **Cópia da linha** | o estado da linha guardado em cada evento do journal |
| **Reconciliação** | comparação periódica que registra mudanças feitas direto na tabela |
| **Outbox** | tabela de saída usada quando os eventos ficam em outro banco |
| **Append-only** | só se acrescenta; nunca se altera nem se apaga |

---

Próximo passo: o [guia de uso](como-usar.md), com o passo a passo de cada modo e o código.
