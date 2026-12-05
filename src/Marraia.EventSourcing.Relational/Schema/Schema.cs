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

/// <summary>Schema versionado do event store de um banco.</summary>
public interface IEventStoreSchema
{
    /// <summary>Versão mais recente.</summary>
    int LatestVersion { get; }
    /// <summary>Versão aplicada no banco (0 = nada).</summary>
    Task<int> GetAppliedVersionAsync(DbConnection connection, CancellationToken cancellationToken);
    /// <summary>Aplica o que falta.</summary>
    Task ApplyAsync(DbConnection connection, CancellationToken cancellationToken);
    /// <summary>SQL para levar o banco de <paramref name="fromVersion"/> até a mais recente (para GMUD).</summary>
    string GenerateScript(int fromVersion);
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
