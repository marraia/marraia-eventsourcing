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

/// <summary>Linha que já existia quando o histórico começou (carga inicial).</summary>
[EventType("es-row-imported", Kind = ChangeKind.Imported)]
public sealed record RowImported : IDomainEvent;
