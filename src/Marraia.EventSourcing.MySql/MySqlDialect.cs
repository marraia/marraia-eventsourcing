using System.Data.Common;
using System.Globalization;
using Marraia.EventSourcing.Relational;
using Marraia.EventSourcing.Relational.Schema;

namespace Marraia.EventSourcing.MySql;

/// <summary>Dialeto MySQL 8.0+. Só usa ADO.NET: funciona com MySqlConnector e com MySql.Data.</summary>
public sealed class MySqlDialect : ISqlDialect
{
    private static readonly HashSet<string> IntegerTypes = new(StringComparer.OrdinalIgnoreCase) { "tinyint", "smallint", "mediumint", "int", "integer", "bigint" };
    private static readonly HashSet<string> CharacterTypes = new(StringComparer.OrdinalIgnoreCase) { "char", "varchar", "text", "tinytext", "mediumtext", "longtext", "enum", "set" };
    private static readonly HashSet<string> BinaryTypes = new(StringComparer.OrdinalIgnoreCase) { "binary", "varbinary", "blob", "tinyblob", "mediumblob", "longblob" };

    /// <inheritdoc />
    public string Quote(string identifier)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(identifier);
        return "`" + identifier.Replace("`", "``", StringComparison.Ordinal) + "`";
    }

    /// <inheritdoc />
    public string RowHash(string tableAlias, IReadOnlyList<string> columns)
    {
        ArgumentNullException.ThrowIfNull(columns);
        var parts = columns.Select(c => $"COALESCE(CAST({tableAlias}.{Quote(c)} AS CHAR), '<null>')");
        return $"MD5(CONCAT_WS('|', {string.Join(", ", parts)}))";
    }

    /// <inheritdoc />
    public string KeyJoin(string tableAlias, TableColumn key, string streamIdExpression)
    {
        ArgumentNullException.ThrowIfNull(key);
        var column = $"{tableAlias}.{Quote(key.Name)}";
        if (CharacterTypes.Contains(key.DataType) && key.CharacterSet is not null && key.Collation is not null)
            return $"{column} = CONVERT({streamIdExpression} USING {key.CharacterSet}) COLLATE {key.Collation}";
        // Número comparado com texto: o MySQL compara como ponto flutuante e não usa o índice. Converte o texto.
        if (IntegerTypes.Contains(key.DataType))
            return $"{column} = CAST({streamIdExpression} AS SIGNED)";
        return $"{column} = {streamIdExpression}";
    }

    /// <inheritdoc />
    public string KeyAsStreamId(string tableAlias, TableColumn key, bool lowerCase)
    {
        ArgumentNullException.ThrowIfNull(key);
        var column = $"{tableAlias}.{Quote(key.Name)}";
        var text = CharacterTypes.Contains(key.DataType) ? $"CONVERT({column} USING utf8mb4)" : $"CAST({column} AS CHAR CHARACTER SET utf8mb4)";
        return $"{(lowerCase ? $"LOWER({text})" : text)} COLLATE utf8mb4_bin";   // a collation de es_streams.stream_id
    }

    /// <inheritdoc />
    public string KeyAsText(string tableAlias, TableColumn key)
    {
        ArgumentNullException.ThrowIfNull(key);
        var column = $"{tableAlias}.{Quote(key.Name)}";
        return CharacterTypes.Contains(key.DataType) ? column : $"CAST({column} AS CHAR)";
    }

    /// <inheritdoc />
    public async Task<TableInfo?> LoadTableAsync(DbConnection connection, string table, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        var columns = new Dictionary<string, TableColumn>(StringComparer.OrdinalIgnoreCase);
        await using (var cmd = Command(connection, """
            SELECT column_name, data_type, character_set_name, collation_name, is_nullable, column_default, extra
            FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = @t ORDER BY ordinal_position
            """, table))
        await using (var r = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            while (await r.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                var name = Text(r, 0)!;
                columns[name] = new TableColumn(name, Text(r, 1)!, Text(r, 2), Text(r, 3),
                    IsNullable: Text(r, 4) == "YES", HasDefault: !r.IsDBNull(5),
                    IsAutoIncrement: (Text(r, 6) ?? "").Contains("auto_increment", StringComparison.OrdinalIgnoreCase));
            }
        }
        if (columns.Count == 0) return null;

        var unique = new List<string>();
        await using (var cmd = Command(connection, """
            SELECT MIN(column_name) FROM information_schema.statistics
            WHERE table_schema = DATABASE() AND table_name = @t AND non_unique = 0
            GROUP BY index_name HAVING COUNT(*) = 1
            """, table))
        await using (var r = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            while (await r.ReadAsync(cancellationToken).ConfigureAwait(false)) unique.Add(Text(r, 0)!);
        }
        return new TableInfo(table, columns, unique);
    }

    /// <inheritdoc />
    public bool IsUniqueViolation(DbException exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        // 1062 = ER_DUP_ENTRY. "Number" existe tanto em MySqlConnector quanto em MySql.Data.
        var number = exception.GetType().GetProperty("Number")?.GetValue(exception);
        return number is int n ? n == 1062 : exception.SqlState == "23000";
    }

    /// <inheritdoc />
    public object? ToColumnValue(string? text, TableColumn column)
    {
        ArgumentNullException.ThrowIfNull(column);
        return text is not null && BinaryTypes.Contains(column.DataType) ? Convert.FromBase64String(text) : text;
    }

    /// <inheritdoc />
    public string Limit(int rows) => "LIMIT " + rows.ToString(CultureInfo.InvariantCulture);

    /// <inheritdoc />
    public async Task<bool> TryLockAsync(DbConnection connection, string name, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        // GET_LOCK vale para o servidor inteiro: o nome do banco entra na trava para bancos diferentes não se bloquearem.
        await using var cmd = Command(connection, "SELECT GET_LOCK(LEFT(CONCAT(DATABASE(), ':', @t), 64), 0)", name);
        var result = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is not null and not DBNull && Convert.ToInt64(result, CultureInfo.InvariantCulture) == 1;
    }

    /// <inheritdoc />
    public async Task UnlockAsync(DbConnection connection, string name, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        if (connection.State != System.Data.ConnectionState.Open) return;
        await using var cmd = Command(connection, "SELECT RELEASE_LOCK(LEFT(CONCAT(DATABASE(), ':', @t), 64))", name);
        await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
    }

    private static DbCommand Command(DbConnection c, string sql, string table)
    {
        var cmd = c.CreateCommand();
        cmd.CommandText = sql;
        var p = cmd.CreateParameter();
        p.ParameterName = "@t";
        p.Value = table;
        cmd.Parameters.Add(p);
        return cmd;
    }

    private static string? Text(DbDataReader r, int i) => r.IsDBNull(i) ? null : r.GetValue(i) switch
    {
        byte[] b => System.Text.Encoding.UTF8.GetString(b),
        var v => Convert.ToString(v, CultureInfo.InvariantCulture),
    };
}
