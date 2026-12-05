using System.Data.Common;
using System.Globalization;
using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using Marraia.EventSourcing.Relational.Schema;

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
/// Em produção, gere o script com <see cref="GenerateScript"/> (um por banco, conforme o papel dele) e aplique por GMUD. <see cref="ApplyAsync"/> existe para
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
    /// Gera o SQL para a GMUD: leva o banco da versão <paramref name="fromVersion"/> (com as partes
    /// <paramref name="appliedParts"/>) até ter as <paramref name="parts"/> na versão mais recente, incluindo o registro
    /// em <c>es_schema_history</c>. Retorna vazio se não houver nada a fazer.
    /// </summary>
    /// <param name="fromVersion">Versão já aplicada no banco (0 para banco sem as tabelas).</param>
    /// <param name="parts">
    /// O papel do banco: <see cref="SchemaParts.SameDatabase"/> (padrão), ou, com os eventos em outro banco,
    /// <see cref="SchemaParts.StateDatabase"/> no banco da tabela e <see cref="SchemaParts.EventLogDatabase"/> no banco do log.
    /// </param>
    /// <param name="appliedParts">
    /// Partes já aplicadas no banco (ignorado quando <paramref name="fromVersion"/> é 0). Omitido: as mesmas de
    /// <paramref name="parts"/>, ou seja, só a atualização de versão.
    /// </param>
    public static string GenerateScript(int fromVersion = 0, SchemaParts parts = SchemaParts.SameDatabase, SchemaParts? appliedParts = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(fromVersion);
        if (parts == SchemaParts.None)
            throw new ArgumentException("Informe ao menos uma parte do schema.", nameof(parts));
        var applied = fromVersion == 0 ? SchemaParts.None : appliedParts ?? parts;
        var missing = parts & ~applied;

        var sb = new StringBuilder();
        foreach (var script in Scripts)
        {
            if (script.Version <= fromVersion)
            {
                // Versão já aplicada, mas sem alguma parte que este banco passou a precisar (ex.: trocou de modo).
                if (missing != SchemaParts.None)
                    AppendSections(sb, script, missing, includeCommon: false);
                continue;
            }

            AppendSections(sb, script, parts, includeCommon: true);
            sb.Append("INSERT INTO es_schema_history (version, description, checksum, parts) VALUES (")
              .Append(script.Version).Append(", '").Append(script.Description.Replace("'", "''", StringComparison.Ordinal))
              .Append("', '").Append(script.Checksum).Append("', '").Append(FormatParts(parts)).AppendLine("');");
            sb.AppendLine();
        }

        if (fromVersion > 0 && missing != SchemaParts.None)
            sb.Append("UPDATE es_schema_history SET parts = '").Append(FormatParts(applied | parts))
              .Append("' WHERE version <= ").Append(fromVersion).AppendLine(";");
        return sb.ToString();
    }

    /// <summary>Lê a versão aplicada no banco (0 se as tabelas não existem).</summary>
    public static async Task<int> GetAppliedVersionAsync(DbConnection connection, CancellationToken ct = default) =>
        (await GetStateAsync(connection, ct).ConfigureAwait(false)).Version;

    /// <summary>Lê a versão e as partes aplicadas no banco.</summary>
    public static async Task<SchemaState> GetStateAsync(DbConnection connection, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        var columns = await ScalarAsync(connection,
            "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = 'es_schema_history'", ct)
            .ConfigureAwait(false);
        if (Convert.ToInt64(columns, CultureInfo.InvariantCulture) == 0)
            return SchemaState.Empty;

        var hasParts = Convert.ToInt64(await ScalarAsync(connection,
            "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = 'es_schema_history' AND column_name = 'parts'", ct)
            .ConfigureAwait(false), CultureInfo.InvariantCulture) > 0;
        var version = Convert.ToInt32(await ScalarAsync(connection, "SELECT COALESCE(MAX(version), 0) FROM es_schema_history", ct)
            .ConfigureAwait(false), CultureInfo.InvariantCulture);
        if (version == 0)
            return SchemaState.Empty;
        if (!hasParts)   // banco criado antes da divisão em partes: tinha todas as tabelas
            return new SchemaState(version, SchemaParts.State | SchemaParts.EventLog | SchemaParts.Outbox);

        var parts = await ScalarAsync(connection, "SELECT parts FROM es_schema_history ORDER BY version DESC LIMIT 1", ct).ConfigureAwait(false);
        return new SchemaState(version, ParseParts(Convert.ToString(parts, CultureInfo.InvariantCulture)));
    }

    /// <summary>
    /// Aplica o que falta para o banco ter as <paramref name="parts"/> na versão mais recente. Só para desenvolvimento e
    /// testes; em produção use <see cref="GenerateScript"/> + GMUD. Funciona com qualquer driver MySQL do .NET.
    /// </summary>
    public static async Task<int> ApplyAsync(DbConnection connection, SchemaParts parts = SchemaParts.SameDatabase, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        var state = await GetStateAsync(connection, ct).ConfigureAwait(false);
        foreach (var statement in SplitStatements(GenerateScript(state.Version, parts, state.Parts)))
        {
            await using var cmd = connection.CreateCommand();
            cmd.CommandText = statement;
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
        return LatestVersion;
    }

    /// <summary>Nomes das partes como ficam no script e em <c>es_schema_history.parts</c>.</summary>
    public static string FormatParts(SchemaParts parts) =>
        string.Join(',', PartNames.Where(p => parts.HasFlag(p.Part) && p.Part != SchemaParts.None).Select(p => p.Name));

    internal static SchemaParts ParseParts(string? text) =>
        (text ?? "").Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Aggregate(SchemaParts.None, (acc, name) => acc | PartNames.FirstOrDefault(p => p.Name == name).Part);

    private static readonly (string Name, SchemaParts Part)[] PartNames =
        [("state", SchemaParts.State), ("event-log", SchemaParts.EventLog), ("outbox", SchemaParts.Outbox)];

    private static void AppendSections(StringBuilder sb, SchemaScript script, SchemaParts parts, bool includeCommon)
    {
        foreach (var (name, sql) in Sections(script.Sql))
        {
            var wanted = name == "common"
                ? includeCommon
                : PartNames.Any(p => p.Name == name && parts.HasFlag(p.Part));
            if (!wanted) continue;
            sb.AppendLine(sql.TrimEnd());
            sb.AppendLine();
        }
    }

    /// <summary>Divide um script nas partes marcadas com <c>-- @part: nome</c>. O cabeçalho antes do primeiro marcador é ignorado.</summary>
    internal static IEnumerable<(string Name, string Sql)> Sections(string sql)
    {
        string? current = null;
        var buffer = new StringBuilder();
        foreach (var line in sql.Split('\n'))
        {
            var trimmed = line.Trim();
            if (trimmed.StartsWith(PartMarker, StringComparison.Ordinal))
            {
                if (current is not null) yield return (current, buffer.ToString());
                current = trimmed[PartMarker.Length..].Trim();
                if (current != "common" && PartNames.All(p => p.Name != current))
                    throw new InvalidOperationException($"Parte de schema desconhecida: '{current}'.");
                buffer.Clear();
                buffer.AppendLine(line);
                continue;
            }
            if (current is not null) buffer.AppendLine(line);
        }
        if (current is not null) yield return (current, buffer.ToString());
    }

    private const string PartMarker = "-- @part:";

    private static async Task<object?> ScalarAsync(DbConnection connection, string sql, CancellationToken ct)
    {
        await using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        return await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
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
