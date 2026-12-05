namespace Marraia.EventSourcing.Events.Builtin;

/// <summary>Âncora para localizar os eventos internos.</summary>
internal static class ExternalChangeEvents;

/// <summary>Linha que apareceu na tabela sem passar pela aplicação (detectada pela reconciliação).</summary>
[EventType("es-row-registered-externally", Kind = ChangeKind.Created)]
public sealed record RowRegisteredExternally : IDomainEvent;

/// <summary>Linha alterada direto no banco, fora da aplicação.</summary>
[EventType("es-row-changed-externally", Kind = ChangeKind.Amended)]
public sealed record RowChangedExternally : IDomainEvent;

/// <summary>Linha apagada direto no banco, fora da aplicação.</summary>
[EventType("es-row-deleted-externally", Kind = ChangeKind.Deleted)]
public sealed record RowDeletedExternally : IDomainEvent;

/// <summary>
/// O id de uma entidade excluída voltou a aparecer na tabela, mas <b>não</b> é a mesma entidade: o id foi reutilizado
/// (TRUNCATE, restauração de backup, contador AUTO_INCREMENT reposto). Começa um <b>novo ciclo de vida</b> no mesmo
/// stream: o histórico não compara o registro novo com o antigo nem o trata como restauração.
/// </summary>
[EventType("es-row-id-reused", Kind = ChangeKind.Created)]
public sealed record RowIdReused : IDomainEvent;

/// <summary>Linha que já existia quando o histórico começou (carga inicial).</summary>
[EventType("es-row-imported", Kind = ChangeKind.Imported)]
public sealed record RowImported : IDomainEvent;
