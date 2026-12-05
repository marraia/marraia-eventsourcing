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

    /// <summary>
    /// Condição de junção entre a chave da tabela e <c>es_streams.stream_id</c> (texto) que usa o <b>índice da tabela</b>:
    /// a conversão fica do lado do <c>stream_id</c>. Sem isso, chave numérica comparada com texto vira varredura completa.
    /// </summary>
    string KeyJoin(string tableAlias, TableColumn key, string streamIdExpression);

    /// <summary>
    /// A chave da tabela convertida no texto de <c>stream_id</c> (mesmo conjunto de caracteres e collation), para a
    /// junção usar o <b>índice de <c>es_streams</c></b>. <paramref name="lowerCase"/>: GUIDs ficam em minúsculas no stream_id.
    /// </summary>
    string KeyAsStreamId(string tableAlias, TableColumn key, bool lowerCase);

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
