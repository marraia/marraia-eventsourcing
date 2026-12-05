using System.Data.Common;
using System.Reflection;
using System.Security.Cryptography;
using System.Text;

namespace Marraia.EventSourcing.MySql.Schema;

/// <summary>Um script de schema versionado.</summary>
/// <param name="Version">Número sequencial, a partir de 1.</param>
/// <param name="Description">Descrição curta (vem do nome do arquivo).</param>
/// <param name="Sql">Conteúdo do script.</param>
/// <param name="Checksum">SHA-256 do conteúdo; detecta script alterado depois de aplicado.</param>
public sealed record SchemaScript(int Version, string Description, string Sql, string Checksum);

/// <summary>
/// Schema do event store no MySQL. Os scripts SQL versionados embutidos neste pacote são a fonte única do schema.
/// </summary>
/// <remarks>
/// Em produção, gere o script com <see cref="GenerateScript"/> e aplique por GMUD. <see cref="ApplyAsync"/> existe para
/// desenvolvimento e testes.
/// </remarks>
public static class MySqlEventStoreSchema
{
    private const string ResourcePrefix = "Marraia.EventSourcing.MySql.Schema.Scripts.";

    /// <summary>Todos os scripts, em ordem de versão.</summary>
    public static IReadOnlyList<SchemaScript> Scripts { get; } = LoadScripts();

    /// <summary>Versão mais recente do schema.</summary>
    public static int LatestVersion => Scripts[^1].Version;

    /// <summary>
    /// Gera o SQL para levar o banco da versão <paramref name="fromVersion"/> até a mais recente,
    /// incluindo o registro em <c>es_schema_history</c>. Retorna vazio se já estiver atualizado.
    /// </summary>
    /// <param name="fromVersion">Versão já aplicada no banco (0 para banco sem as tabelas).</param>
    public static string GenerateScript(int fromVersion = 0)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(fromVersion);
        var sb = new StringBuilder();
        foreach (var script in Scripts.Where(s => s.Version > fromVersion))
        {
            sb.AppendLine(script.Sql.TrimEnd());
            sb.AppendLine();
            sb.Append("INSERT INTO es_schema_history (version, description, checksum) VALUES (")
              .Append(script.Version).Append(", '").Append(script.Description.Replace("'", "''", StringComparison.Ordinal))
              .Append("', '").Append(script.Checksum).AppendLine("');");
            sb.AppendLine();
        }
        return sb.ToString();
    }

    /// <summary>Lê a versão aplicada no banco (0 se as tabelas não existem).</summary>
    public static async Task<int> GetAppliedVersionAsync(DbConnection connection, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        await using var exists = connection.CreateCommand();
        exists.CommandText = "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 'es_schema_history'";
        if (Convert.ToInt64(await exists.ExecuteScalarAsync(ct).ConfigureAwait(false), System.Globalization.CultureInfo.InvariantCulture) == 0)
            return 0;

        await using var cmd = connection.CreateCommand();
        cmd.CommandText = "SELECT COALESCE(MAX(version), 0) FROM es_schema_history";
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false), System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// Aplica os scripts pendentes. Só para desenvolvimento e testes; em produção use <see cref="GenerateScript"/> + GMUD.
    /// Funciona com qualquer driver MySQL do .NET (MySqlConnector ou MySql.Data).
    /// </summary>
    public static async Task<int> ApplyAsync(DbConnection connection, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        var applied = await GetAppliedVersionAsync(connection, ct).ConfigureAwait(false);
        var sql = GenerateScript(applied);
        foreach (var statement in SplitStatements(sql))
        {
            await using var cmd = connection.CreateCommand();
            cmd.CommandText = statement;
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
        return LatestVersion;
    }

    internal static IEnumerable<string> SplitStatements(string sql)
    {
        var withoutComments = string.Join('\n', sql.Split('\n')
            .Where(l => !l.TrimStart().StartsWith("--", StringComparison.Ordinal)));
        return withoutComments.Split(';')
            .Select(s => s.Trim())
            .Where(s => s.Length > 0);
    }

    private static List<SchemaScript> LoadScripts()
    {
        var assembly = typeof(MySqlEventStoreSchema).Assembly;
        var scripts = assembly.GetManifestResourceNames()
            .Where(n => n.StartsWith(ResourcePrefix, StringComparison.Ordinal) && n.EndsWith(".sql", StringComparison.Ordinal))
            .Select(n => Load(assembly, n))
            .OrderBy(s => s.Version)
            .ToList();

        for (var i = 0; i < scripts.Count; i++)
            if (scripts[i].Version != i + 1)
                throw new InvalidOperationException($"Scripts de schema fora de sequência: esperado {i + 1}, encontrado {scripts[i].Version}.");
        return scripts;
    }

    private static SchemaScript Load(Assembly assembly, string resource)
    {
        var file = resource[ResourcePrefix.Length..^".sql".Length];          // 001_initial
        var separator = file.IndexOf('_', StringComparison.Ordinal);
        var version = int.Parse(file[..separator].TrimStart('_'), System.Globalization.CultureInfo.InvariantCulture);
        using var stream = assembly.GetManifestResourceStream(resource)!;
        using var reader = new StreamReader(stream, Encoding.UTF8);
        var sql = reader.ReadToEnd().Replace("\r\n", "\n", StringComparison.Ordinal);
        var checksum = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(sql)));
        return new SchemaScript(version, file[(separator + 1)..].Replace('_', ' '), sql, checksum);
    }
}
