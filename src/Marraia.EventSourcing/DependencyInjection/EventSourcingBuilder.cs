using Marraia.EventSourcing.Events;
using Marraia.EventSourcing.Metadata;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Marraia.EventSourcing.DependencyInjection;

/// <summary>Configuração da biblioteca: provider, eventos e entidades. Os pacotes de provider acrescentam métodos.</summary>
public sealed class EventSourcingBuilder
{
    internal EventSourcingBuilder(IServiceCollection services, EventTypeRegistry registry)
    {
        Services = services;
        Registry = registry;
    }

    /// <summary>Serviços da aplicação.</summary>
    public IServiceCollection Services { get; }

    /// <summary>Registro dos tipos de evento.</summary>
    public EventTypeRegistry Registry { get; }

    /// <summary>Registra todos os eventos do assembly que contém <typeparamref name="T"/>.</summary>
    public EventSourcingBuilder AddEventTypesFromAssemblyContaining<T>()
    {
        Registry.Register(typeof(T).Assembly);
        return this;
    }

    /// <summary>Usa um provider próprio de autor/correlação (o pacote AspNetCore traz um pronto).</summary>
    public EventSourcingBuilder UseEventContextProvider<TProvider>() where TProvider : class, IEventContextProvider
    {
        Services.Replace(ServiceDescriptor.Scoped<IEventContextProvider, TProvider>());
        return this;
    }
}

/// <summary>Registro na injeção de dependência.</summary>
public static class EventSourcingServiceCollectionExtensions
{
    /// <summary>Adiciona a Marraia.EventSourcing.</summary>
    public static IServiceCollection AddEventSourcing(this IServiceCollection services, Action<EventSourcingBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var registry = new EventTypeRegistry();
        services.AddSingleton(registry);
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddScoped<IEventContextProvider, DefaultEventContextProvider>();
        services.TryAddScoped<EventMetadataFactory>();

        configure(new EventSourcingBuilder(services, registry));
        return services;
    }
}
