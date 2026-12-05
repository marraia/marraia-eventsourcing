using System.Data.Common;
using Marraia.EventSourcing.DependencyInjection;
using Marraia.EventSourcing.MySql;
using Marraia.EventSourcing.Relational.Connections;
using Marraia.MySql.Repositories.Interfaces;
using Marraia.MySql.UoW.Interfaces;
using Microsoft.Extensions.DependencyInjection;

namespace Marraia.EventSourcing.MarraiaMySql;

/// <summary>Ponte com Marraia.MySql.</summary>
public static class MarraiaMySqlEventSourcingExtensions
{
    /// <summary>
    /// Usa a <c>IDbConnectionFactory</c> e a transação do <c>IUnitOfWork</c> do Marraia.MySql. Chame depois de
    /// <c>services.AddMySql(connectionString)</c>. Grave o evento dentro de <c>unitOfWork.BeginTransaction()</c>.
    /// </summary>
    /// <exception cref="EventSourcingUsageException">
    /// Marraia.MySql não registrado, ou registrado no modo singleton (que compartilharia a transação entre requisições).
    /// </exception>
    public static EventSourcingBuilder UseMarraiaMySql(this EventSourcingBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var transaction = builder.Services.LastOrDefault(d => d.ServiceType == typeof(ITransactionBase))
            ?? throw new EventSourcingUsageException("Chame services.AddMySql(connectionString) do Marraia.MySql antes de UseMarraiaMySql().");
        if (transaction.Lifetime != ServiceLifetime.Scoped)
            throw new EventSourcingUsageException(
                $"O ITransactionBase do Marraia.MySql está registrado como {transaction.Lifetime} (modo AddMySqlSingleton). " +
                "Nesse modo a transação seria compartilhada entre requisições; use services.AddMySql(connectionString).");

        return builder.UseMySql<MarraiaMySqlConnections>();
    }
}

/// <summary>Conexões pela fábrica do Marraia.MySql; transação pelo <c>ITransactionBase</c> da requisição.</summary>
internal sealed class MarraiaMySqlConnections(IDbConnectionFactory factory, ITransactionBase transactionBase) : IEventStoreConnections
{
    public DbConnection CreateConnection() =>
        factory.CreateConnection() as DbConnection
        ?? throw new EventSourcingUsageException("A IDbConnectionFactory do Marraia.MySql não devolveu uma DbConnection.");

    public DbTransaction? GetAmbientTransaction() =>
        transactionBase.GetDbTransaction() is DbTransaction { Connection: not null } tx ? tx : null;
}
