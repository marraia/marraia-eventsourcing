# ADR-0004 — Cada banco recebe só as tabelas do seu papel

- **Status:** aceita (implementada)
- **Data:** 2026-12-05
- **Relacionadas:** [ADR-0001](0001-dois-modos-sobre-o-mesmo-nucleo.md), [ADR-0002](0002-eventos-no-mesmo-banco-ou-em-outro.md)

## Contexto

O script de schema `001` criava as sete tabelas `es_*` em qualquer banco: `es_events`, `es_streams`, `es_outbox`,
`es_settings`, `es_schema_history`, `es_checkpoints` e `es_subject_keys`. Isso deixava tabelas vazias e sem uso.

- **Com os eventos em outro banco (ADR-0002)**, o banco da tabela ficava com um `es_events` vazio e o banco do
  histórico com `es_streams`, `es_outbox` e `es_settings` vazias.
- **No mesmo banco**, `es_outbox` também ficava vazia.
- **Em qualquer caso**, `es_checkpoints` (projeções) e `es_subject_keys` (LGPD) ficavam vazias, porque ainda não existem
  as funcionalidades que as usam.

Quem abre o banco (DBA, GMUD, outro desenvolvedor) não consegue entender por que cada tabela está ali. No banco
principal da aplicação, que é o do legado, cada tabela a mais precisa de justificativa.

## Decisão

1. **O schema é dividido em partes** (`SchemaParts`), marcadas no script com `-- @part: <nome>`:

   | Parte | Tabelas | Por que existe |
   |---|---|---|
   | `common` | `es_schema_history` | versão e partes aplicadas no banco; vai em todo banco com tabelas `es_*` |
   | `state` | `es_streams`, `es_settings` | controle gravado na mesma transação da tabela: versão, cópia da linha, marcadores |
   | `event-log` | `es_events` | o histórico |
   | `outbox` | `es_outbox` | eventos a caminho do histórico em outro banco, gravados na mesma transação da tabela |

2. **Cada banco recebe as partes do seu papel:**

   | Banco | Partes (`SchemaParts`) | Tabelas |
   |---|---|---|
   | Mesmo banco (padrão) | `SameDatabase` = state + event-log | `es_streams`, `es_settings`, `es_events`, `es_schema_history` |
   | Banco da tabela, histórico em outro banco | `StateDatabase` = state + outbox | `es_streams`, `es_settings`, `es_outbox`, `es_schema_history` |
   | Banco do histórico | `EventLogDatabase` = event-log | `es_events`, `es_schema_history` |

3. **`es_schema_history` registra as partes** (coluna `parts`). O startup confere versão **e** partes:
   - em `SchemaMode.Validate`, falha e diz o script a gerar;
   - em `SchemaMode.Auto`, acrescenta só o que falta, sem repetir a versão.

   Isso cobre a troca de modo: um banco que estava no modo mesmo banco e passa a precisar de `es_outbox`.

4. **`es_checkpoints` e `es_subject_keys` saíram do `001`.** Elas entram em scripts futuros (`002`, …), junto com as
   projeções em segundo plano e com o crypto-shredding. O compromisso do ADR-0001 com LGPD era **o formato do evento**
   já preparado, e isso não muda. A tabela de chaves só faz sentido quando houver quem a use.

5. **API:**
   - `MySqlEventStoreSchema.GenerateScript(fromVersion, parts, appliedParts)` gera um script por banco para a GMUD;
   - `GetStateAsync` lê a versão e as partes aplicadas;
   - `ApplyAsync(connection, parts)`, só para desenvolvimento e testes.

## Consequências

- Cada tabela `es_*` num banco tem um motivo para estar ali, e esse motivo está documentado.
- Com os eventos em outro banco, a GMUD passa a ter **dois scripts**, um para cada banco.
- Bancos criados antes desta mudança, sem a coluna `parts`, são lidos como tendo todas as partes, o que é verdade: eles
  tinham todas as tabelas. Não há migração obrigatória. As tabelas vazias que sobraram podem ser removidas à mão.
- O `001` mudou de conteúdo antes da primeira publicação no NuGet. Depois de publicado, um script aplicado **não muda
  mais**: mudanças entram como um novo script, seguindo a mesma divisão em partes.
