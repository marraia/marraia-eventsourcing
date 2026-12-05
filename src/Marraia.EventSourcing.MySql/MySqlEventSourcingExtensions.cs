using System.Data.Common;
using Marraia.EventSourcing.DependencyInjection;
using Marraia.EventSourcing.MySql.Schema;
using Marraia.EventSourcing.Relational;
using Marraia.EventSourcing.Relational.Connections;
using Marraia.EventSourcing.Relational.Schema;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using MySqlConnector;

namespace Marraia.EventSourcing.MySql;

/// <summary>Registro do provider MySQL.</summary>
public static class MySqlEventSourcingExtensions
{
    /// <summary>
    /// MySQL com MySqlConnector. Para gravar na mesma transação da sua tabela, informe a transação com
    /// <see cref="IEventStoreTransaction.Enlist"/> (ou use uma ponte, como <c>UseMarraiaMySql()</c>).
    /// </summary>
    public static EventSourcingBuilder UseMySql(this EventSourcingBuilder builder, string connectionString)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        return builder.UseMySql(_ => new MySqlConnection(connectionString));
    }

    /// <summary>MySQL com uma fábrica de conexões própria (qualquer driver ADO.NET de MySQL).</summary>
    public static EventSourcingBuilder UseMySql(this EventSourcingBuilder builder, Func<IServiceProvider, DbConnection> connectionFactory)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(connectionFactory);
        AddMySqlDialect(builder.Services);
        builder.Services.TryAddScoped(sp => new FactoryEventStoreConnections(() => connectionFactory(sp)));
        builder.Services.TryAddScoped<IEventStoreConnections>(sp => sp.GetRequiredService<FactoryEventStoreConnections>());
        builder.Services.TryAddScoped<IEventStoreTransaction>(sp => sp.GetRequiredService<FactoryEventStoreConnections>());
        return builder;
    }

    /// <summary>
    /// MySQL com uma origem de conexões e transação própria. Usado pelas pontes (ex.: Marraia.MySql).
    /// </summary>
    public static EventSourcingBuilder UseMySql<TConnections>(this EventSourcingBuilder builder) where TConnections : class, IEventStoreConnections
    {
        ArgumentNullException.ThrowIfNull(builder);
        AddMySqlDialect(builder.Services);
        builder.Services.TryAddScoped<IEventStoreConnections, TConnections>();
        return builder;
    }

    /// <summary>
    /// Guarda os eventos em <b>outro banco MySQL</b>. O banco do estado (o da sua tabela) fica só com o controle
    /// (<c>es_streams</c>) e a outbox (<c>es_outbox</c>); <c>es_events</c> passa a ficar no banco informado aqui.
    /// O histórico aparece no outro banco em segundos; as consultas já incluem o que ainda está na outbox.
    /// </summary>
    /// <param name="builder">Configuração.</param>
    /// <param name="connectionString">String de conexão do banco do log (MySqlConnector).</param>
    /// <param name="configure">Intervalo, lote, retenção e reenvio.</param>
    public static EventSourcingBuilder UseSeparateMySqlEventLog(this EventSourcingBuilder builder, string connectionString,
        Action<Relational.EventLog.EventLogOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        AddMySqlDialect(builder.Services);
        return builder.UseSeparateEventLog(_ => new MySqlConnection(connectionString), configure);
    }

    private static void AddMySqlDialect(IServiceCollection services)
    {
        services.TryAddSingleton<ISqlDialect, MySqlDialect>();
        services.TryAddSingleton<IEventStoreSchema, MySqlSchema>();
    }
}

/// <summary><see cref="IEventStoreSchema"/> sobre os scripts de <see cref="MySqlEventStoreSchema"/>.</summary>
internal sealed class MySqlSchema : IEventStoreSchema
{
    public int LatestVersion => MySqlEventStoreSchema.LatestVersion;
    public Task<SchemaState> GetStateAsync(DbConnection connection, CancellationToken cancellationToken) => MySqlEventStoreSchema.GetStateAsync(connection, cancellationToken);
    public Task ApplyAsync(DbConnection connection, SchemaParts parts, CancellationToken cancellationToken) => MySqlEventStoreSchema.ApplyAsync(connection, parts, cancellationToken);
    public string GenerateScript(SchemaState from, SchemaParts parts) => MySqlEventStoreSchema.GenerateScript(from.Version, parts, from.Parts);
}
