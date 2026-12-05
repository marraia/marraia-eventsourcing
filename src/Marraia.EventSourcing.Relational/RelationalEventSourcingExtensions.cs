using Marraia.EventSourcing.DependencyInjection;
using Marraia.EventSourcing.History;
using Marraia.EventSourcing.Journal;
using Marraia.EventSourcing.Relational.Hosting;
using Marraia.EventSourcing.Relational.Journal;
using Marraia.EventSourcing.Relational.Schema;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace Marraia.EventSourcing.Relational;

/// <summary>Registro do modo Histórico de eventos e das opções relacionais.</summary>
public static class RelationalEventSourcingExtensions
{
    /// <summary>
    /// Modo <b>Histórico de eventos</b> para uma tabela existente: a tabela continua sendo a fonte da verdade do estado;
    /// a biblioteca registra um evento por mudança, sem alterar a estrutura da tabela.
    /// </summary>
    /// <param name="builder">Configuração.</param>
    /// <param name="streamType">Nome estável do tipo de entidade (ex.: <c>payment</c>). Nunca mude depois de gravar.</param>
    /// <param name="configure">Tabela, colunas, agrupamento e detecção de mudanças externas.</param>
    public static EventSourcingBuilder AddEventJournal<TState, TKey>(this EventSourcingBuilder builder, string streamType,
        Action<EventJournalBuilder<TState, TKey>> configure) where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(streamType);
        ArgumentNullException.ThrowIfNull(configure);

        var definition = new JournalDefinition<TState, TKey>(streamType);
        configure(new EventJournalBuilder<TState, TKey>(definition));
        definition.Validate();

        var s = builder.Services;
        AddRelationalCore(s);
        s.AddSingleton(definition);
        s.AddSingleton<IJournalRegistration>(new JournalRegistration<TState, TKey>(definition));
        s.TryAddSingleton<JournalEngine<TState, TKey>>();
        s.TryAddScoped<IEventJournal<TState, TKey>, RelationalEventJournal<TState, TKey>>();
        s.TryAddScoped<IEventHistory<TState, TKey>, RelationalEventHistory<TState, TKey>>();
        s.AddScoped<IExternalChangeCapture, RelationalExternalChangeCapture<TState, TKey>>();
        return builder;
    }

    /// <summary>Opções relacionais (schema no startup, espera pelo banco).</summary>
    public static EventSourcingBuilder ConfigureRelational(this EventSourcingBuilder builder, Action<RelationalEventStoreOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.Configure(configure);
        return builder;
    }

    private static void AddRelationalCore(IServiceCollection s)
    {
        if (s.Any(d => d.ServiceType == typeof(TableInfoCache))) return;
        s.AddSingleton<TableInfoCache>();
        s.AddOptions<RelationalEventStoreOptions>();
        s.AddHostedService<EventStoreStartup>();
        s.AddHostedService<ExternalChangeWorker>();
    }
}
