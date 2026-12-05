namespace Marraia.EventSourcing.History;

/// <summary>Nome do campo no histórico e na comparação de versões (padrão: nome da propriedade em camelCase).</summary>
[AttributeUsage(AttributeTargets.Property | AttributeTargets.Parameter, Inherited = false)]
public sealed class AuditNameAttribute(string name) : Attribute
{
    /// <summary>Nome exibido.</summary>
    public string Name { get; } = name;
}

/// <summary>O campo não aparece no histórico nem na comparação de versões.</summary>
[AttributeUsage(AttributeTargets.Property | AttributeTargets.Parameter, Inherited = false)]
public sealed class AuditIgnoreAttribute : Attribute;
