# ADR-0003 — Exclusão, restauração, id reutilizado e recargas em massa

- **Status:** aceita (item 1 implementado; itens 2 a 4 são direção, ainda não implementados)
- **Data:** 2026-12-05
- **Relacionadas:** [ADR-0001](0001-dois-modos-sobre-o-mesmo-nucleo.md), [ADR-0002](0002-eventos-no-mesmo-banco-ou-em-outro.md)

## Contexto

No modo Histórico de eventos, a tabela existente é a verdade do estado, o DELETE é físico e o histórico de cada linha é
um stream identificado pela **chave primária** da tabela. As chaves dos sistemas do dono da biblioteca são
`AUTO_INCREMENT` (`INT`/`BIGINT`) ou GUID com índice, e muitas tabelas têm FKs. Surgiram quatro questões:

1. **Id reutilizado.** A reconciliação, ao achar uma linha com o id de um stream excluído, gravava
   `es-row-registered-externally` **no stream antigo**, como se o registro tivesse voltado. Se o id foi reutilizado por
   outra entidade (TRUNCATE, restauração de backup, `ALTER TABLE ... AUTO_INCREMENT`, contador atrasado após troca de
   primária), o histórico de duas entidades diferentes se misturava, e o diff mostrava uma "alteração" que não existiu.
   Do mesmo jeito, a aplicação não tinha como registrar uma entidade nova num id que já foi de um registro excluído.
2. **Restaurar com `AUTO_INCREMENT` e FKs.** `RestoreRowAsync` recria a linha com todas as colunas da cópia, inclusive
   a PK. O MySQL aceita um valor explícito numa coluna `AUTO_INCREMENT` se ele estiver livre (no 8.0 o contador é
   persistido e o id excluído não é reaproveitado). Mas a restauração pode falhar por FK para um pai excluído (1452),
   por chave única ocupada (1062), por colunas geradas (3105) ou por colunas que mudaram desde a exclusão. Hoje o erro
   do MySQL sobe cru, e colunas removidas da tabela são descartadas em silêncio.
3. **Recarga em massa.** Há processos que apagam tudo e reinserem os mesmos registros com **ids novos**. O histórico de
   cada id termina em "excluído" e um histórico novo começa, sem ligação entre eles. Cada carga gera 2N eventos.
4. **Filhos apagados em cascata** (`ON DELETE CASCADE`) não voltam quando o pai é restaurado.

## Decisão

### 1. Id reutilizado abre um novo ciclo de vida no mesmo stream (implementado)

- Novo evento interno **`es-row-id-reused`** (`RowIdReused`, `Kind = Created`), gravado pela reconciliação e pelo
  `SyncAsync` quando uma linha aparece com o id de um stream excluído.
- **`Kind = Created` num stream excluído deixou de ser erro** no `RecordAsync`: é a aplicação dizendo "este id agora é
  de outra entidade". Para trazer de volta a **mesma** entidade, o caminho continua sendo `Kind = Restored` ou
  `RestoreRowAsync`.
- O histórico ganhou **`Lifecycle`** em `HistoryEntry` e `VersionedState` (começa em 1 e sobe a cada `Created` depois
  de uma exclusão). Na fronteira, o diff é calculado **contra o vazio**, não contra o registro excluído, e não aparece
  `isDeleted: true → false`.
- O stream continua o mesmo (mesmo `stream_id`, versões seguidas) e os eventos antigos ficam intactos.

**Por que não um stream novo** (ex.: `stream_id` com sufixo de geração): exigiria renomear eventos já gravados, o que
quebra o append-only e, com o log em outro banco (ADR-0002), seria uma operação entre dois bancos. Também exigiria
mudar o schema (GMUD). O marcador de ciclo resolve o problema real (não misturar entidades no diff e na auditoria)
sem nada disso.

### 2. Restauração: um registro por vez, com checagem prévia e erro claro (direção)

- A biblioteca valida antes do INSERT: PK livre, pai existente, chave única livre e colunas compatíveis.
- Erros do MySQL viram `RestoreConflictException` com motivo tipado: `PkOcupada`, `PaiAusente(tabela, id)`,
  `UnicaViolada(indice)`, `SchemaDrift(colunas)`, `NaoRestauravel` (LGPD). A checagem não elimina a corrida até o
  INSERT, então a tradução do erro continua necessária.
- Colunas `GENERATED` são sempre ignoradas. Colunas de timestamp (`DEFAULT/ON UPDATE CURRENT_TIMESTAMP`) seguem
  `RestoreOptions`: voltam com o valor antigo ou com "agora". Uma diferença entre a cópia e a tabela atual vira
  **aviso ou erro explícito**, nunca descarte silencioso.
- **Sem restauração em cascata automática.** Decidir se os filhos voltam é regra de negócio. Na v1, a biblioteca
  oferece `PlanRestoreAsync` (só leitura, a partir das FKs do `information_schema`), que mostra o que bloqueia, os
  filhos apagados na mesma operação e a ordem pai → filho. O sistema executa os passos numa única transação.
- Um stream cujos dados pessoais foram eliminados (LGPD) fica marcado como **não restaurável**.

### 3. Recarga em massa: "excluiu, é outro registro" é o padrão (direção)

- **Padrão (como hoje):** o stream é a PK física. Apagar e reinserir com outro id é outro registro, com outro
  histórico. Esconder isso numa continuidade falsa enganaria a auditoria: o id realmente mudou para FKs, integrações e URLs.
- **Recomendação ao sistema:** trocar "apaga e recria" por **upsert/merge** (`UPDATE` no que existe, `INSERT` no que
  é novo, `DELETE` no que saiu da origem). Ids estáveis, só diferenças reais viram eventos, volume mínimo.
- **v1, opcional por entidade: chave de negócio como vínculo, nunca como identidade.**
  - Configuração: `.WithBusinessKey(r => (r["empresa_id"], r["sku"]))`.
  - Um índice chave → stream, e os eventos `es-row-superseded` (no stream antigo) e `es-row-supersedes` (no novo).
  - A reconciliação pareia exclusões e inclusões **do mesmo ciclo** com a mesma chave. Só cria o vínculo com chave
    única e não nula. Em caso de ambiguidade, grava `es-link-ambiguous` e não vincula.
  - Consultas: `GetLineageAsync` (segue a cadeia) e comparação entre gerações, que mostra inclusive a troca de id.
  - Chave de negócio como **identidade** do stream foi descartada: se ela mudar, se repetir ou vier nula, os streams se
    fundem ou se dividem errado.
- **v2:** `BeginBatchAsync("recarga")` para processos que passam pela biblioteca. Os eventos do lote saem agrupados
  ("Recarga #42: 10.000 substituídos, 3 excluídos, 5 novos").

### 4. Correlação de operações (direção)

Eventos de exclusão gravados pela biblioteca levam o correlation id da operação. Os eventos externos de um mesmo ciclo
de reconciliação compartilham um id de ciclo. Isso alimenta o plano de restauração (filhos apagados junto) e o
resumo de lotes.

## Consequências

- O histórico não mistura mais entidades diferentes que tiveram o mesmo id. Quem mostra o diff entre versões deve
  conferir `Lifecycle`: versões de ciclos diferentes são entidades diferentes.
- Um stream pode ter mais de um ciclo. As versões não recomeçam em 1 no ciclo novo.
- Restaurar após um id reutilizado não é possível enquanto a linha nova existir, porque a linha já existe. Se o
  registro novo também for excluído, `RestoreRowAsync` restaura o último ciclo, que é o registro novo.
- Recargas com ids novos continuam gerando 2N eventos até o processo virar upsert ou adotar a chave de negócio (v1).
  É preciso uma política de arquivamento de streams excluídos (v2).
- LGPD: cada recarga copia os dados pessoais para um stream novo. A eliminação precisa seguir os vínculos (v1).

## Fases

| Fase | Itens |
|---|---|
| **Feito** | `es-row-id-reused`, `Kind = Created` em stream excluído, `Lifecycle` no histórico |
| MVP | tradução de erros na restauração, ignorar colunas geradas, aviso de diferença de schema, documentar upsert |
| v1 | `PlanRestoreAsync`, correlation id na exclusão, não restaurável (LGPD), chave de negócio como vínculo, `GetLineageAsync` |
| v2 | restauração em lote por correlação, `BeginBatchAsync`, arquivamento de streams excluídos, detecção de triggers |

## Perguntas em aberto (dono da biblioteca)

1. Restaurar o pai deve oferecer os filhos, ou cada tabela é independente?
2. Diferença de schema na restauração bloqueia ou só avisa?
3. `updated_at` e similares voltam com o valor antigo ou com "agora"?
4. As tabelas com recarga em massa têm uma chave de negócio única e estável, com índice único?
5. Alguém precisa do histórico atravessando recargas, ou só do registro físico?
6. O processo de recarga pode virar upsert? Quem é o dono dele?
7. Acontece TRUNCATE ou restauração de backup nessas tabelas?
