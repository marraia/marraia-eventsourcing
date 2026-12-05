namespace Marraia.EventSourcing.Events;

/// <summary>Classificação do evento no histórico e na auditoria.</summary>
public enum ChangeKind
{
    /// <summary>Não classificado: aparece no histórico, mas não entra nos totais da auditoria.</summary>
    Other = 0,
    /// <summary>A entidade passou a existir.</summary>
    Created = 1,
    /// <summary>A entidade foi alterada.</summary>
    Amended = 2,
    /// <summary>A entidade foi excluída.</summary>
    Deleted = 3,
    /// <summary>Uma entidade excluída voltou a existir.</summary>
    Restored = 4,
    /// <summary>A entidade já existia e foi trazida pela carga inicial.</summary>
    Imported = 5,
}
