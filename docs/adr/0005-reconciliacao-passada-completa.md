# ADR-0005 — Reconciliação: passada completa a cada ciclo, rápida e por uma instância só

- **Status:** aceita (implementada)
- **Data:** 2026-12-05
- **Relacionadas:** [ADR-0003](0003-exclusao-restauracao-e-id-reutilizado.md)

## Contexto

A reconciliação compara cada linha da tabela existente com a impressão digital guardada em `es_streams` para
encontrar o que o legado alterou, apagou ou incluiu direto no banco. Medindo a versão anterior com tabelas grandes
(MySQL 8.4 no Docker Desktop, Windows), apareceram quatro problemas:

1. **Consulta quadrática com chave numérica.** A junção comparava a chave `BIGINT` com o `stream_id` (texto). O MySQL
   compara número com texto como ponto flutuante e não usa índice. Com **20 mil linhas**, uma passada **sem nenhuma
   mudança** levava **82 s**. Com **1 milhão**, a primeira consulta passou de 10 minutos sem terminar.
2. **Mudanças adiadas.** Cada ciclo registrava no máximo `BatchSize` (500) mudanças; uma carga em massa do legado
   levava vários ciclos para entrar no histórico.
3. **Uma transação por linha**, e todas as tabelas em sequência no mesmo processo.
4. **Sem trava entre instâncias.** Com 3 réplicas da aplicação, a mesma varredura rodava 3 vezes no banco principal.

O dono da biblioteca definiu que, com muito dado, **a reconciliação precisa terminar a passada no mesmo ciclo**:
espalhar a tabela por vários ciclos deixaria mudanças do legado horas fora do histórico.

## Decisão

1. **Uma instância por vez, por tabela:** trava no banco (`GET_LOCK`, nome `es_reconcile:<stream_type>`). Quem não
   consegue a trava pula o ciclo. Vale também para a carga inicial.
2. **Passada completa no mesmo ciclo, em blocos pela chave** (`BatchSize`, padrão 5.000 linhas por consulta). Cada
   consulta é curta e usa índice; a passada só termina quando a tabela inteira foi vista.
   - **Lado da tabela** (alterações, inclusões, ids reutilizados): a impressão digital é comparada **no banco**, com a
     junção pelo índice de `es_streams` (`stream_id = chave convertida em texto`). Só voltam as linhas a registrar.
   - **Lado do controle** (exclusões): blocos de `es_streams` juntados com a tabela pelo índice da tabela (o texto do
     `stream_id` é convertido para o tipo da chave: `CAST(... AS SIGNED)` para números, `CONVERT ... COLLATE` para texto).
   - Os dois lados rodam ao mesmo tempo, em conexões separadas.
3. **Gravação em lotes e em paralelo:** as mudanças encontradas se acumulam entre os blocos e são gravadas em
   transações de 100 linhas, em até 4 conexões ao mesmo tempo. A ordem é segura porque cada linha tem a sua trava em
   `es_streams`. Se um lote falha, ele é repetido linha a linha; só a linha com problema fica para o próximo ciclo.
4. **Tabelas em paralelo no worker:** as tabelas que vencem no mesmo ciclo rodam ao mesmo tempo, e o próximo ciclo de
   cada uma conta a partir do **fim** da passada (uma passada longa não emenda na seguinte).

## Medição (MySQL 8.4 no Docker Desktop, Windows, buffer pool de 1 GB)

Tabela com chave `BIGINT AUTO_INCREMENT`, 4 colunas mapeadas; "12 mil mudanças" = 10.000 alterações, 1.000 exclusões
e 1.000 inclusões feitas por SQL direto.

| Cenário | Antes | Depois |
|---|---|---|
| 20 mil linhas, passada sem mudanças | 82 s | 1,4 s |
| 20 mil linhas, 1.220 mudanças até registrar tudo | 263 s (3 ciclos) | 9 s (1 ciclo + confirmação) |
| 1 milhão de linhas, passada sem mudanças | não terminou (> 10 min) | **~14 s** |
| 1 milhão de linhas, 12 mil mudanças até registrar tudo | — | **~59 s** (1 ciclo + confirmação) |
| 2 tabelas de 1 milhão, passada sem mudanças | — | 32 s em sequência, 25 s em paralelo |

O ganho do paralelismo entre tabelas foi pequeno porque o MySQL do Docker Desktop tem CPU limitada e já estava
ocupado com uma tabela; num servidor com folga ele deve render mais (não medido). Os números servem para ordem de
grandeza: meça no ambiente real antes de escolher o intervalo.

## Consequências

- A passada continua **lendo a tabela inteira a cada ciclo**: com 1 milhão de linhas são ~14 s de leitura no banco
  principal. O custo agora é linear e previsível, mas não some.
- **Escolha do intervalo por tabela** (`DetectExternalChanges(every: ...)`): o intervalo deve ser bem maior que a
  duração da passada. Tabelas grandes: de minutos a horas; a verificação em cada comando (`SyncAsync`) continua
  impedindo que o sistema sobrescreva uma mudança do legado sem registrá-la.
- A captura pelo binlog (Google Datastream) eliminaria a varredura, mas foi decidido mantê-la **fora da biblioteca**
  ([ADR-0006](0006-datastream-fora-da-biblioteca.md)): o detalhe físico do legado vai para o BigQuery, e a
  reconciliação continua sendo a captura da biblioteca. Para reduzir o custo da varredura, ver os próximos passos abaixo.
- `DetectExternalChanges(every, batchSize)`: `batchSize` passou a significar **linhas lidas por consulta** (padrão
  5.000), não mais "mudanças por ciclo".

## Próximos passos (não implementados)

- Modo incremental por coluna de data de alteração (`updated_at`), quando a tabela tiver uma confiável.
- Leitura das diferenças numa réplica de leitura, com gravação no banco principal.
- Métricas: duração da passada, linhas lidas, mudanças registradas.
