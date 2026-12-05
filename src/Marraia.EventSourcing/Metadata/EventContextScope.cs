namespace Marraia.EventSourcing.Metadata;

/// <summary>
/// Define autor e origem para as gravações feitas dentro do bloco, em workers e jobs sem requisição.
/// </summary>
/// <example><code>using (EventContextScope.Begin("job-fechamento", EventSources.Api)) { ... }</code></example>
public static class EventContextScope
{
    private static readonly AsyncLocal<EventContext?> Current = new();

    /// <summary>Contexto ativo, se houver.</summary>
    public static EventContext? Active => Current.Value;

    /// <summary>Abre um escopo; feche com <c>Dispose</c>.</summary>
    public static IDisposable Begin(string performedBy, string source = EventSources.Api, string? correlationId = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(performedBy);
        var previous = Current.Value;
        Current.Value = new EventContext(performedBy, correlationId ?? Guid.NewGuid().ToString("N"), null, source);
        return new Restore(previous);
    }

    private sealed class Restore(EventContext? previous) : IDisposable
    {
        public void Dispose() => Current.Value = previous;
    }
}

/// <summary>Contexto padrão quando nada foi configurado: autor <c>system</c>, correlação pelo trace atual.</summary>
internal sealed class DefaultEventContextProvider : IEventContextProvider
{
    public EventContext GetCurrent() => new(
        "system",
        System.Diagnostics.Activity.Current?.TraceId.ToString() ?? Guid.NewGuid().ToString("N"),
        null,
        EventSources.Api);
}

/// <summary>Monta o <see cref="EventMetadata"/> de uma gravação: escopo ativo &gt; provider; tempo do <see cref="TimeProvider"/>.</summary>
public sealed class EventMetadataFactory(IEventContextProvider provider, TimeProvider timeProvider)
{
    /// <summary>Metadados para gravar agora.</summary>
    public EventMetadata Create()
    {
        var context = EventContextScope.Active ?? provider.GetCurrent();
        return new EventMetadata(timeProvider.GetUtcNow(), context.PerformedBy, context.CorrelationId, context.CausationId, context.Source);
    }
}
