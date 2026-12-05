using System.Data.Common;
using Marraia.EventSourcing.Relational.Schema;

namespace Marraia.EventSourcing.Relational;

/// <summary>O que muda de um banco relacional para outro. O resto do SQL é comum.</summary>
public interface ISqlDialect
{
    /// <summary>Identificador entre aspas do banco.</summary>
    string Quote(string identifier);

    /// <summary>Expressão SQL da impressão digital da linha (só colunas mapeadas, calculada pelo banco).</summary>
    string RowHash(string tableAlias, IReadOnlyList<string> columns);

    /// <summary>Condição de junção entre a chave da tabela e <c>es_streams.stream_id</c> (texto).</summary>
    string KeyJoin(string tableAlias, TableColumn key, string streamIdExpression);

    /// <summary>Expressão que converte a chave da tabela em texto.</summary>
    string KeyAsText(string tableAlias, TableColumn key);

    /// <summary>Lê a estrutura de uma tabela existente; <c>null</c> se não existe.</summary>
    Task<TableInfo?> LoadTableAsync(DbConnection connection, string table, CancellationToken cancellationToken);

    /// <summary>Violação de chave única (concorrência).</summary>
    bool IsUniqueViolation(DbException exception);

    /// <summary>Converte o texto da cópia da linha no valor do parâmetro para gravar na coluna.</summary>
    object? ToColumnValue(string? text, TableColumn column);

    /// <summary>Cláusula LIMIT/FETCH.</summary>
    string Limit(int rows);

    /// <summary>
    /// Tenta obter uma trava nomeada, de sessão, sem esperar (só uma instância da aplicação faz o trabalho).
    /// O nome vale para o banco atual da conexão.
    /// </summary>
    Task<bool> TryLockAsync(DbConnection connection, string name, CancellationToken cancellationToken);

    /// <summary>Libera a trava obtida por <see cref="TryLockAsync"/>.</summary>
    Task UnlockAsync(DbConnection connection, string name, CancellationToken cancellationToken);
}
