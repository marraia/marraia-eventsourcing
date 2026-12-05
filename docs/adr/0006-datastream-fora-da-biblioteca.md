# ADR-0006 — Google Datastream fica fora da biblioteca

- **Status:** aceita (decisão de desenho; nada a implementar na biblioteca)
- **Data:** 2026-12-05
- **Relacionadas:** [ADR-0001](0001-dois-modos-sobre-o-mesmo-nucleo.md), [ADR-0002](0002-eventos-no-mesmo-banco-ou-em-outro.md), [ADR-0005](0005-reconciliacao-passada-completa.md)

## Contexto

No modo Histórico de eventos, processos legados gravam direto na tabela sem passar pela biblioteca. Hoje isso é
capturado pela reconciliação (ADR-0005), com três limites: duas mudanças no mesmo intervalo viram uma, a hora é a da
detecção, e a passada lê a tabela inteira a cada ciclo. O plano anterior dizia que, numa v2, a captura "poderia ser
trocada pelo Google Datastream sem mudar os eventos".

A dúvida do dono: o Datastream entra **dentro** da biblioteca (como fonte de captura do legado) ou fica **fora**, como
um processo à parte que leva as tabelas físicas para o BigQuery (views e cópias de cada versão)?

**O que nenhuma opção com Datastream resolve:** o binlog (formato ROW) traz a linha antes e depois, a hora em que a
transação foi confirmada e a posição no log. Não traz o **usuário da aplicação** nem o **motivo**. O Datastream resolve
**a hora real** e **cada alteração separada**; não resolve **quem** nem **por quê**.

- Para **quem** no legado: um usuário de banco por processo legado, ou o log de auditoria do Cloud SQL.
- Para **motivo**: só o processo legado passando pelo sistema (ou chamando `RecordAsync`).

## Opções

| Critério | A: dentro da biblioteca | **B: fora, Datastream → BigQuery** | C: BigQuery alimentando o event store |
|---|---|---|---|
| Cada alteração do legado, com hora real | sim, na tela da aplicação | sim, no BigQuery | sim, na tela, com mais atraso |
| Quem / motivo do legado | não | não | não |
| Atraso (a confirmar) | segundos a minutos | minutos | minutos + intervalo do job |
| Biblioteca presa ao Google | sim (pacote) | **não** | sim |
| Complexidade | alta, na biblioteca | baixa, em SQL | alta |
| Quem mantém | mantenedor da biblioteca | time de dados/plataforma | os dois |
| LGPD | event store + arquivos no Cloud Storage | cópia no BigQuery (ponto mais fraco) | BigQuery + event store |
| Reconciliação | vira rede de segurança | continua, com intervalo maior | continua |

**Por que não A.**
- A biblioteca teria de separar as próprias gravações das do legado olhando o binlog, que não agrupa por transação
  na saída do Datastream (a confirmar). Comparar pela impressão digital não é exato: se o legado gravar um valor igual
  a uma versão anterior, a mudança dele seria descartada por engano.
- Teria de aceitar versões fora da ordem do tempo: uma mudança do legado em t1 que chega depois de um `RecordAsync`
  em t2 ganharia versão maior com hora menor.
- Ordem, repetição e checkpoint dos arquivos, disputa com `SyncAsync` e com a reconciliação, e nova carga quando o
  binlog expira: muito código difícil de testar, preso ao Google, numa biblioteca genérica (MySQL, Postgres, Mongo)
  mantida por uma pessoa.

**Por que não C.** Tem as complexidades de A, mais atraso dobrado, custo de consulta no BigQuery a cada leitura e o
fluxo invertido (da análise de volta para o banco transacional).

## Decisão

1. **O Datastream fica fora da biblioteca.** Quando o negócio precisar do detalhe físico do legado, ele vem de um
   processo à parte: **Cloud SQL → Datastream → BigQuery** (modo append-only), sob responsabilidade de quem cuida
   dos dados no GCP. No BigQuery:
   - versões e comparação de cada linha com `LAG()` sobre as linhas ordenadas;
   - estado atual com `QUALIFY ROW_NUMBER()`;
   - exclusões físicas.
2. **A biblioteca continua com o histórico de intenção** (`RecordAsync`: motivo, autor) e com a **reconciliação**
   como rede de segurança para o legado. Nenhuma dependência do Google.
3. **Opcional, sem acoplar a biblioteca:** replicar também `es_events` para o BigQuery e criar uma view que junta a
   mudança física com o evento de intenção (`stream_id`, hora, impressão digital). Ela mostra o que tem motivo (veio
   pelo sistema) e o que é do legado. Os dois mundos se cruzam **no BigQuery, só para leitura**, nunca no event store.
   Com o histórico em outro banco (ADR-0002), esse banco também precisa ser fonte do Datastream.
4. **A documentação deixa de prometer** "trocar a captura pelo Datastream sem mudar os eventos".

### Gatilhos para reabrir A (como pacote separado, ex.: `Marraia.EventSourcing.GoogleDatastream`)

Só se valerem **os dois**:
- o negócio exigir ver o detalhe do legado **na tela da aplicação**, com atraso de segundos;
- **e** a reconciliação, mesmo incremental ou lendo de uma réplica, não couber no intervalo exigido para alguma tabela.

Se isso acontecer, o canal é Cloud Storage + Pub/Sub, e não ler do BigQuery.

## Consequências

- **Biblioteca:** nenhum código muda. Seguem os próximos passos do ADR-0005, que reduzem o custo da varredura sem
  CDC: modo incremental por `updated_at`, leitura em réplica, métricas.
- **POC:** nenhum código muda.
- **Duas fontes de auditoria:** a tela (intenção + reconciliação) e o BigQuery (cada mudança física). Precisam estar
  documentadas para não darem respostas diferentes sem explicação; a view unificada (item 3) ajuda.
- **LGPD é o ponto mais fraco:** cada versão de cada linha com dado pessoal fica copiada no BigQuery, e o
  crypto-shredding da biblioteca não chega lá. Antes de ligar o stream: excluir colunas pessoais do stream (a
  confirmar se o Datastream filtra por coluna), segurança por coluna no BigQuery, expiração de partição, plano de
  eliminação e aprovação do DPO. A recuperação de versões antigas do BigQuery (time travel) segura cópias por alguns
  dias (a confirmar).
- **GMUD no Cloud SQL** (valores a confirmar): binlog ligado (vem com backup e recuperação a um ponto no tempo),
  `binlog_format=ROW`, `binlog_row_image=FULL`, retenção do binlog maior que a parada máxima do stream; usuário de
  replicação (`REPLICATION SLAVE`, `REPLICATION CLIENT`, `SELECT`); rede (IP privado ou lista de IPs); IAM da conta do
  Datastream. Mudar flags pode reiniciar a instância.
- **Retenção do binlog curta** + stream parado = nova carga e um buraco no histórico do BigQuery.
- **Custo:** Datastream por volume processado, armazenamento do BigQuery (o append-only cresce sem limite: partição
  com expiração) e consultas das views (a confirmar).

## A confirmar na documentação do Google

Destinos atuais do Datastream; modos merge e append-only no BigQuery e os campos de `datastream_metadata` (id para
eliminar repetição, ordem); filtro por coluna; leitura a partir de réplica de leitura; flags e retenção exigidas;
preço; restrições de DML em linhas recém-gravadas por streaming; time travel e fail-safe do BigQuery.

## Perguntas em aberto (dono)

1. Quem precisa ver o detalhe do legado: o cliente na tela de histórico, ou auditoria e compliance?
2. Com que frequência e volume o legado grava? Quais processos? Usam usuários de banco diferentes?
3. **Quem** no legado é obrigatório? Se for, a resposta é usuário por processo ou auditoria do Cloud SQL.
4. Existe time de dados/plataforma dono do BigQuery e do Datastream? A empresa já usa Datastream?
5. O DPO aceita dados de pagamento com dados pessoais no BigQuery? Com que retenção e quais colunas excluídas?
6. Que atraso é aceitável para uma mudança do legado aparecer, e onde?
7. A recuperação a um ponto no tempo (e o binlog) já está ligada no Cloud SQL de produção? Com quantos dias?
8. Há plano para os processos legados passarem pelo sistema ou pelo `RecordAsync`?

## Próximos passos (fora da biblioteca)

1. Validar os itens "a confirmar" na documentação do Google.
2. Spike num Cloud SQL que não seja produção: stream de uma tabela para o BigQuery (append-only); medir atraso, GB
   processados e custo; montar as views de versões, comparação e exclusões; testar duas mudanças no mesmo intervalo.
3. Medir a reconciliação no Cloud SQL real para calibrar os intervalos (os números do ADR-0005 são do Docker).
4. GMUD (flags, usuário de replicação, rede, IAM) junto com a aprovação do DPO.
