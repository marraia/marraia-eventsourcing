using System.Reflection;
using Marraia.EventSourcing.Aggregates;
using Marraia.EventSourcing.DependencyInjection;
using Marraia.EventSourcing.Relational.Aggregates;
using System.Data.Common;
using Marraia.EventSourcing.History;
using Marraia.EventSourcing.Journal;
using Marraia.EventSourcing.Relational.Connections;
using Marraia.EventSourcing.Relational.EventLog;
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
        EnsureNotRegistered(s, definition.StreamType, definition.Table, typeof(TState));
        AddRelationalCore(s);
        s.AddSingleton(definition);
        s.AddSingleton<IJournalRegistration>(new JournalRegistration<TState, TKey>(definition));
        s.TryAddSingleton<JournalEngine<TState, TKey>>();
        s.TryAddScoped<IEventJournal<TState, TKey>, RelationalEventJournal<TState, TKey>>();
        s.AddSingleton(HistoryShape<TState>.ForJournal(definition));
        s.TryAddScoped<IEventHistory<TState, TKey>, RelationalEventHistory<TState, TKey>>();
        s.AddScoped<IExternalChangeCapture, RelationalExternalChangeCapture<TState, TKey>>();
        return builder;
    }

    /// <summary>
    /// Modo <b>Event Sourcing</b>: os eventos são a fonte da verdade do agregado; não há tabela de estado obrigatória.
    /// Se o agregado implementa <see cref="IHasState{TState}"/>, o histórico, a comparação entre versões e a auditoria
    /// (<c>IEventHistory&lt;TState, TKey&gt;</c>) ficam disponíveis como no modo Histórico de eventos.
    /// </summary>
    /// <param name="builder">Configuração.</param>
    /// <param name="streamType">Nome estável do tipo de entidade (ex.: <c>invoice</c>). Nunca mude depois de gravar.</param>
    /// <param name="configure">Agrupamento da auditoria e projeções inline.</param>
    public static EventSourcingBuilder AddEventSourced<TAggregate, TKey>(this EventSourcingBuilder builder, string streamType,
        Action<EventSourcedBuilder<TAggregate, TKey>>? configure = null)
        where TAggregate : AggregateRoot<TKey> where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(streamType);
        if (!AggregateFactory<TAggregate>.CanCreate)
            throw new EventSourcingUsageException($"{typeof(TAggregate).Name} precisa de um construtor sem parâmetros (pode ser privado): a biblioteca o usa para reconstruir o agregado.");

        var definition = new EventSourcedDefinition<TAggregate, TKey>(streamType);
        configure?.Invoke(new EventSourcedBuilder<TAggregate, TKey>(definition));

        var stateType = typeof(TAggregate).GetInterfaces()
            .FirstOrDefault(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IHasState<>))?.GetGenericArguments()[0];
        var s = builder.Services;
        EnsureNotRegistered(s, streamType, null, stateType);
        AddRelationalCore(s);
        s.AddSingleton(definition);
        s.AddSingleton(new StreamRegistration(streamType, null, stateType));
        s.TryAddScoped<RelationalAggregateRepository<TAggregate, TKey>>();
        s.TryAddScoped<IAggregateRepository<TAggregate, TKey>>(sp => sp.GetRequiredService<RelationalAggregateRepository<TAggregate, TKey>>());
        s.TryAddScoped<IProjectionRebuilder<TAggregate>>(sp => sp.GetRequiredService<RelationalAggregateRepository<TAggregate, TKey>>());
        foreach (var projection in definition.Projections) s.TryAddScoped(projection);
        if (stateType is not null)
            typeof(RelationalEventSourcingExtensions).GetMethod(nameof(AddAggregateHistory), BindingFlags.NonPublic | BindingFlags.Static)!
                .MakeGenericMethod(typeof(TAggregate), stateType, typeof(TKey)).Invoke(null, [s, streamType]);
        return builder;
    }

    private static void AddAggregateHistory<TAggregate, TState, TKey>(IServiceCollection s, string streamType)
        where TAggregate : IHasState<TState>, IEventSourcedAggregate where TKey : notnull
    {
        s.AddSingleton(AggregateHistory.Shape<TAggregate, TState>(streamType));
        s.TryAddScoped<IEventHistory<TState, TKey>, RelationalEventHistory<TState, TKey>>();
    }

    /// <summary>
    /// Cada tipo de entidade (journal ou agregado) tem nome, tabela e tipo de estado próprios. O journal e o histórico
    /// são resolvidos pelo tipo do estado, e o nome fica gravado em todos os eventos.
    /// </summary>
    private static void EnsureNotRegistered(IServiceCollection services, string streamType, string? table, Type? stateType)
    {
        var existing = services.Select(d => d.ImplementationInstance).Select(i => i switch
        {
            IJournalRegistration j => new StreamRegistration(j.StreamType, j.Table, j.StateType),
            StreamRegistration r => r,
            _ => null,
        }).OfType<StreamRegistration>();

        foreach (var other in existing)
        {
            var what = other.Table is null ? $"o agregado '{other.StreamType}'" : $"o journal '{other.StreamType}' (tabela '{other.Table}')";
            if (string.Equals(other.StreamType, streamType, StringComparison.Ordinal))
                throw new EventSourcingUsageException($"O nome '{streamType}' já é usado por {what}. Cada tipo de entidade precisa de um nome próprio.");
            if (table is not null && string.Equals(other.Table, table, StringComparison.OrdinalIgnoreCase))
                throw new EventSourcingUsageException($"A tabela '{table}' já está mapeada no journal '{other.StreamType}'. Mapeie cada tabela uma única vez.");
            if (stateType is not null && other.StateType == stateType)
                throw new EventSourcingUsageException($"O tipo {stateType.Name} já é o estado de {what}. Use um tipo de estado por entidade (o histórico é resolvido por ele).");
        }
    }

    /// <summary>Um tipo de entidade registrado (para as validações de nomes repetidos).</summary>
    private sealed record StreamRegistration(string StreamType, string? Table, Type? StateType);

    /// <summary>Opções relacionais (schema no startup, espera pelo banco).</summary>
    public static EventSourcingBuilder ConfigureRelational(this EventSourcingBuilder builder, Action<RelationalEventStoreOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.Configure(configure);
        return builder;
    }

    /// <summary>
    /// Guarda os eventos em <b>outro banco</b>, do mesmo tipo do banco do estado (ex.: MySQL → MySQL).
    /// Na transação da aplicação a biblioteca grava o controle (<c>es_streams</c>) e o evento na outbox (<c>es_outbox</c>);
    /// um worker leva os eventos para <c>es_events</c> no outro banco em segundos, em ordem e sem duplicar.
    /// O código da aplicação (<c>RecordAsync</c>) não muda. Sem esta chamada, tudo fica no mesmo banco (padrão).
    /// </summary>
    /// <param name="builder">Configuração.</param>
    /// <param name="connectionFactory">Conexão nova (fechada) para o banco do log.</param>
    /// <param name="configure">Intervalo, lote, retenção e reenvio.</param>
    public static EventSourcingBuilder UseSeparateEventLog(this EventSourcingBuilder builder, Func<IServiceProvider, DbConnection> connectionFactory,
        Action<EventLogOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(connectionFactory);
        AddRelationalCore(builder.Services);
        builder.Services.Replace(ServiceDescriptor.Singleton(new EventLogPlacement(connectionFactory)));
        if (configure is not null) builder.Services.Configure(configure);
        return builder;
    }

    private static void AddRelationalCore(IServiceCollection s)
    {
        if (s.Any(d => d.ServiceType == typeof(TableInfoCache))) return;
        s.AddSingleton<TableInfoCache>();
        s.AddOptions<RelationalEventStoreOptions>();
        s.AddOptions<EventLogOptions>();
        s.TryAddSingleton(EventLogPlacement.SameDatabase);
        s.TryAddScoped<IEventLog>(sp =>
        {
            var placement = sp.GetRequiredService<EventLogPlacement>();
            var dialect = sp.GetRequiredService<ISqlDialect>();
            return placement.IsSeparate
                ? new RelationalEventLog(() => placement.CreateSeparateConnection(sp), dialect)
                : new RelationalEventLog(sp.GetRequiredService<IEventStoreConnections>().CreateConnection, dialect);
        });
        s.TryAddScoped<IEventLogStatus, RelationalEventLogStatus>();
        s.AddHostedService<EventStoreStartup>();
        s.AddHostedService<ExternalChangeWorker>();
        s.AddHostedService<OutboxDeliveryWorker>();
    }
}
