namespace Marraia.EventSourcing;

/// <summary>Origem de um evento. Valores próprios também são aceitos.</summary>
public static class EventSources
{
    /// <summary>Gravado pela aplicação (com autor e motivo).</summary>
    public const string Api = "api";
    /// <summary>Carga inicial de registros que já existiam na tabela.</summary>
    public const string Import = "import";
    /// <summary>Mudança feita direto no banco, fora da aplicação, detectada depois.</summary>
    public const string Legacy = "legacy";
}

/// <summary>Quem, quando e de onde: gravado junto com cada evento, sem que o domínio precise saber.</summary>
/// <param name="OccurredAt">Instante UTC (microssegundos).</param>
/// <param name="PerformedBy">Autor da mudança.</param>
/// <param name="CorrelationId">Identificador da requisição ou do processo que originou a mudança.</param>
/// <param name="CausationId">Evento ou comando que causou este, quando houver.</param>
/// <param name="Source">Origem: <see cref="EventSources"/> ou um valor próprio.</param>
public sealed record EventMetadata(
    DateTimeOffset OccurredAt,
    string PerformedBy,
    string CorrelationId,
    string? CausationId,
    string Source);

/// <summary>Contexto atual (autor, correlação, origem) usado para preencher <see cref="EventMetadata"/>.</summary>
public sealed record EventContext(string PerformedBy, string CorrelationId, string? CausationId, string Source);

/// <summary>
/// Fornece o contexto atual. O pacote AspNetCore registra uma implementação que lê o usuário da requisição;
/// em workers use <c>EventContextScope.Begin(...)</c>.
/// </summary>
public interface IEventContextProvider
{
    /// <summary>Contexto da operação atual.</summary>
    EventContext GetCurrent();
}
