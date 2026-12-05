using System.Data.Common;

namespace Marraia.EventSourcing.Relational.Connections;

/// <summary>
/// De onde a biblioteca tira conexões e a transação da aplicação. Implementado pelos providers e pelas pontes
/// (ex.: Marraia.MySql).
/// </summary>
public interface IEventStoreConnections
{
    /// <summary>Uma conexão nova, fechada, para leituras e processos em segundo plano.</summary>
    DbConnection CreateConnection();

    /// <summary>A transação aberta pela aplicação na operação atual, se houver.</summary>
    DbTransaction? GetAmbientTransaction();
}

/// <summary>
/// Para aplicações sem ponte: informe a transação em que a sua tabela está sendo gravada, antes de chamar o journal.
/// </summary>
/// <example><code>
/// await using var tx = await connection.BeginTransactionAsync();
/// eventStoreTransaction.Enlist(tx);
/// </code></example>
public interface IEventStoreTransaction
{
    /// <summary>Usa esta transação nas gravações desta operação (escopo da requisição).</summary>
    void Enlist(DbTransaction transaction);
}

/// <summary>Conexões a partir de uma fábrica, com transação informada por <see cref="IEventStoreTransaction"/>.</summary>
public sealed class FactoryEventStoreConnections(Func<DbConnection> factory) : IEventStoreConnections, IEventStoreTransaction
{
    private DbTransaction? _transaction;

    /// <inheritdoc />
    public DbConnection CreateConnection() => factory();

    /// <inheritdoc />
    public DbTransaction? GetAmbientTransaction() => _transaction?.Connection is null ? null : _transaction;

    /// <inheritdoc />
    public void Enlist(DbTransaction transaction)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        _transaction = transaction;
    }
}
