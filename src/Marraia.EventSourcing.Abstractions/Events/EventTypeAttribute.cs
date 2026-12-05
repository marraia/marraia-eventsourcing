namespace Marraia.EventSourcing.Events;

/// <summary>
/// Nome estável com que o evento é gravado. O nome do tipo C# pode mudar (refatoração, namespace);
/// o nome gravado nunca muda.
/// </summary>
/// <example><code>[EventType("payment-amended", Version = 2, Kind = ChangeKind.Amended)]</code></example>
[AttributeUsage(AttributeTargets.Class, Inherited = false)]
public sealed class EventTypeAttribute : Attribute
{
    /// <summary>Cria o atributo.</summary>
    /// <param name="name">Nome em kebab-case, único e imutável (ex.: <c>payment-amended</c>).</param>
    public EventTypeAttribute(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        Name = name;
    }

    /// <summary>Nome gravado no event store.</summary>
    public string Name { get; }

    /// <summary>Versão do formato do payload. Só cresce; versões antigas são convertidas por upcasters na leitura.</summary>
    public int Version { get; init; } = 1;

    /// <summary>Como o evento aparece no histórico e na auditoria.</summary>
    public ChangeKind Kind { get; init; } = ChangeKind.Other;
}
