using System.Data.Common;

namespace Marraia.EventSourcing.Relational.Schema;

/// <summary>O que fazer com o schema do event store (tabelas <c>es_*</c>) no startup.</summary>
public enum SchemaMode
{
    /// <summary>Padrão e recomendado em produção: só valida; falha se faltar algo (aplique o script gerado por GMUD).</summary>
    Validate = 0,
    /// <summary>Cria/atualiza as tabelas <c>es_*</c>. Para desenvolvimento e testes.</summary>
    Auto = 1,
    /// <summary>Não verifica nada.</summary>
    None = 2,
}

/// <summary>
/// Partes do schema <c>es_*</c>. Cada banco recebe só as partes do papel dele, para não ter tabela sem uso.
/// <c>es_schema_history</c> existe em todos.
/// </summary>
[Flags]
public enum SchemaParts
{
    /// <summary>Nenhuma.</summary>
    None = 0,
    /// <summary><c>es_streams</c> (versão, impressão digital e cópia da linha) e <c>es_settings</c> (marcadores). Banco da tabela.</summary>
    State = 1,
    /// <summary><c>es_events</c>: o histórico.</summary>
    EventLog = 2,
    /// <summary><c>es_outbox</c>: eventos a caminho do log em outro banco. Banco da tabela.</summary>
    Outbox = 4,

    /// <summary>Eventos no mesmo banco da tabela: <c>es_streams</c>, <c>es_settings</c> e <c>es_events</c>.</summary>
    SameDatabase = State | EventLog,
    /// <summary>Banco da tabela quando os eventos ficam em outro banco: <c>es_streams</c>, <c>es_settings</c> e <c>es_outbox</c>.</summary>
    StateDatabase = State | Outbox,
    /// <summary>Banco do log quando os eventos ficam em outro banco: só <c>es_events</c>.</summary>
    EventLogDatabase = EventLog,
}

/// <summary>O que já está aplicado num banco: a versão e as partes.</summary>
/// <param name="Version">Versão aplicada (0 = nada).</param>
/// <param name="Parts">Partes aplicadas.</param>
public sealed record SchemaState(int Version, SchemaParts Parts)
{
    /// <summary>Banco sem as tabelas <c>es_*</c>.</summary>
    public static SchemaState Empty { get; } = new(0, SchemaParts.None);

    /// <summary>Está na versão <paramref name="latest"/> e tem todas as <paramref name="required"/>?</summary>
    public bool Satisfies(int latest, SchemaParts required) => Version >= latest && (Parts & required) == required;
}

/// <summary>Schema versionado do event store de um banco.</summary>
public interface IEventStoreSchema
{
    /// <summary>Versão mais recente.</summary>
    int LatestVersion { get; }
    /// <summary>Versão e partes aplicadas no banco.</summary>
    Task<SchemaState> GetStateAsync(DbConnection connection, CancellationToken cancellationToken);
    /// <summary>Aplica o que falta para o banco ter as <paramref name="parts"/> na versão mais recente.</summary>
    Task ApplyAsync(DbConnection connection, SchemaParts parts, CancellationToken cancellationToken);
    /// <summary>SQL para levar o banco de <paramref name="from"/> até ter as <paramref name="parts"/> na versão mais recente (para GMUD).</summary>
    string GenerateScript(SchemaState from, SchemaParts parts);
}

/// <summary>Uma coluna de uma tabela existente.</summary>
public sealed record TableColumn(string Name, string DataType, string? CharacterSet, string? Collation, bool IsNullable, bool HasDefault, bool IsAutoIncrement);

/// <summary>Estrutura de uma tabela existente, lida do catálogo do banco.</summary>
public sealed record TableInfo(string Name, IReadOnlyDictionary<string, TableColumn> Columns, IReadOnlyCollection<string> UniqueSingleColumns);

/// <summary>Opções relacionais.</summary>
public sealed class RelationalEventStoreOptions
{
    /// <summary>Tratamento do schema no startup.</summary>
    public SchemaMode SchemaMode { get; set; } = SchemaMode.Validate;

    /// <summary>Quanto tempo o startup espera o banco ficar disponível.</summary>
    public TimeSpan StartupConnectTimeout { get; set; } = TimeSpan.FromSeconds(60);
}
