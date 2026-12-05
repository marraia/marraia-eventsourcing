using System.Reflection;
using System.Text.Json;
using Marraia.EventSourcing.Events;
using Marraia.EventSourcing.Serialization;

namespace Marraia.EventSourcing.Events;

/// <summary>Um tipo de evento registrado.</summary>
/// <param name="Name">Nome estável gravado.</param>
/// <param name="Version">Versão do formato.</param>
/// <param name="Kind">Como aparece no histórico.</param>
/// <param name="ClrType">Tipo C#.</param>
public sealed record EventTypeInfo(string Name, int Version, ChangeKind Kind, Type ClrType);

/// <summary>
/// Mapa nome estável ↔ tipo C#. Montado no startup; falha cedo com tipo sem <see cref="EventTypeAttribute"/>
/// ou nome repetido.
/// </summary>
public sealed class EventTypeRegistry
{
    private readonly Dictionary<string, EventTypeInfo> _byName = new(StringComparer.Ordinal);
    private readonly Dictionary<Type, EventTypeInfo> _byType = [];

    /// <summary>Cria o registro com os eventos internos da biblioteca.</summary>
    public EventTypeRegistry() => Register(typeof(Builtin.ExternalChangeEvents).Assembly, onlyNamespaceOf: typeof(Builtin.ExternalChangeEvents));

    /// <summary>Tipos registrados.</summary>
    public IReadOnlyCollection<EventTypeInfo> All => _byName.Values;

    /// <summary>Registra todos os eventos (<see cref="IDomainEvent"/> concretos) do assembly.</summary>
    public void Register(Assembly assembly, Type? onlyNamespaceOf = null)
    {
        ArgumentNullException.ThrowIfNull(assembly);
        foreach (var type in assembly.GetTypes().Where(t =>
                     typeof(IDomainEvent).IsAssignableFrom(t) && t is { IsAbstract: false, IsInterface: false }
                     && (onlyNamespaceOf is null || t.Namespace == onlyNamespaceOf.Namespace)))
            Register(type);
    }

    /// <summary>Registra um tipo de evento.</summary>
    public void Register(Type type)
    {
        ArgumentNullException.ThrowIfNull(type);
        if (_byType.ContainsKey(type)) return;

        var attribute = type.GetCustomAttribute<EventTypeAttribute>()
            ?? throw new EventSourcingUsageException($"O evento {type.FullName} não tem [EventType(\"nome-estavel\")].");
        if (_byName.TryGetValue(attribute.Name, out var existing))
            throw new EventSourcingUsageException(
                $"O nome de evento '{attribute.Name}' está em {existing.ClrType.FullName} e em {type.FullName}. Nomes precisam ser únicos.");

        var info = new EventTypeInfo(attribute.Name, attribute.Version, attribute.Kind, type);
        _byName[info.Name] = info;
        _byType[type] = info;
    }

    /// <summary>Informações do tipo do evento.</summary>
    public EventTypeInfo Get(IDomainEvent domainEvent)
    {
        ArgumentNullException.ThrowIfNull(domainEvent);
        return _byType.TryGetValue(domainEvent.GetType(), out var info)
            ? info
            : throw new EventSourcingUsageException(
                $"O evento {domainEvent.GetType().FullName} não foi registrado. Use AddEventTypesFromAssemblyContaining<T>().");
    }

    /// <summary>Procura pelo nome gravado.</summary>
    public EventTypeInfo? Find(string name) => _byName.GetValueOrDefault(name);

    /// <summary>Serializa o payload com o formato congelado.</summary>
    public static string Serialize(IDomainEvent domainEvent) =>
        JsonSerializer.Serialize(domainEvent, domainEvent.GetType(), EventJson.Options);

    /// <summary>Desserializa; retorna <c>null</c> se o nome não está registrado nesta aplicação.</summary>
    public IDomainEvent? Deserialize(string name, string json) =>
        Find(name) is { } info ? (IDomainEvent?)JsonSerializer.Deserialize(json, info.ClrType, EventJson.Options) : null;
}
