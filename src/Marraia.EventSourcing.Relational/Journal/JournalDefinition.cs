using System.Linq.Expressions;
using System.Reflection;
using Marraia.EventSourcing.Text;

namespace Marraia.EventSourcing.Relational.Journal;

/// <summary>Como a exclusão acontece na sua tabela.</summary>
public enum DeleteMode
{
    /// <summary>A linha é apagada (DELETE). A cópia guardada no histórico permite restaurar.</summary>
    Physical = 0,
}

/// <summary>Uma propriedade do estado mapeada para uma coluna.</summary>
public sealed record ColumnMapping(string Property, string Column, Type PropertyType);

/// <summary>Configuração de um tipo de entidade no modo Histórico de eventos.</summary>
public sealed class JournalDefinition<TState, TKey> where TKey : notnull
{
    internal JournalDefinition(string streamType) => StreamType = streamType;

    /// <summary>Tipo da entidade (ex.: <c>payment</c>).</summary>
    public string StreamType { get; }
    /// <summary>Nome da tabela existente.</summary>
    public string Table { get; internal set; } = "";
    /// <summary>Chave da tabela.</summary>
    public ColumnMapping Key { get; internal set; } = null!;
    /// <summary>Colunas mapeadas (sem a chave).</summary>
    public IReadOnlyList<ColumnMapping> Columns => _columns;
    /// <summary>Propriedade usada como agrupamento (ex.: cliente), se houver.</summary>
    public ColumnMapping? Partition { get; internal set; }
    /// <summary>Exclusão.</summary>
    public DeleteMode DeleteMode { get; internal set; } = DeleteMode.Physical;
    /// <summary>Intervalo da reconciliação; <c>null</c> = desligada.</summary>
    public TimeSpan? ReconcileEvery { get; internal set; }
    /// <summary>Linhas lidas por consulta na reconciliação e na carga inicial (a passada completa é feita no mesmo ciclo).</summary>
    public int BatchSize { get; internal set; } = 5000;
    /// <summary>Faz a carga inicial no startup, se ainda não foi feita.</summary>
    public bool ImportBaselineOnStartup { get; internal set; }

    internal readonly List<ColumnMapping> _columns = [];

    /// <summary>Colunas da impressão digital: as mapeadas, menos a chave.</summary>
    public IReadOnlyList<string> HashColumns => _columns.Select(c => c.Column).ToList();

    /// <summary>Converte a chave em texto (como fica em <c>stream_id</c>).</summary>
    internal static string KeyToText(TKey key) => InvariantText.Format(key)!;

    /// <summary>Converte o texto de <c>stream_id</c> na chave.</summary>
    internal static TKey KeyFromText(string text) => (TKey)InvariantText.Parse(text, typeof(TKey))!;

    internal void Validate()
    {
        if (string.IsNullOrWhiteSpace(Table)) throw new EventSourcingUsageException($"{StreamType}: informe a tabela com .Table(\"nome\", ...).");
        if (Key is null) throw new EventSourcingUsageException($"{StreamType}: informe a chave com .Key(x => x.Id, \"coluna\").");
        if (_columns.Count == 0) throw new EventSourcingUsageException($"{StreamType}: mapeie ao menos uma coluna com .Column(...).");
        var duplicated = _columns.Select(c => c.Column).Append(Key.Column).GroupBy(c => c, StringComparer.OrdinalIgnoreCase).FirstOrDefault(g => g.Count() > 1);
        if (duplicated is not null) throw new EventSourcingUsageException($"{StreamType}: a coluna '{duplicated.Key}' foi mapeada mais de uma vez.");
    }
}

/// <summary>Configuração fluente do modo Histórico de eventos.</summary>
public sealed class EventJournalBuilder<TState, TKey> where TKey : notnull
{
    internal EventJournalBuilder(JournalDefinition<TState, TKey> definition) => Definition = definition;

    internal JournalDefinition<TState, TKey> Definition { get; }

    /// <summary>Tabela existente e o mapeamento das colunas. A tabela nunca é alterada pela biblioteca.</summary>
    public EventJournalBuilder<TState, TKey> Table(string table, Action<TableMappingBuilder<TState, TKey>> map)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(table);
        ArgumentNullException.ThrowIfNull(map);
        Definition.Table = table;
        map(new TableMappingBuilder<TState, TKey>(Definition));
        return this;
    }

    /// <summary>Agrupamento usado na auditoria (ex.: o cliente). A propriedade precisa estar mapeada.</summary>
    public EventJournalBuilder<TState, TKey> PartitionBy<TProp>(Expression<Func<TState, TProp>> property)
    {
        var name = Member.Name(property);
        Definition.Partition = Definition.Columns.FirstOrDefault(c => c.Property == name)
            ?? (Definition.Key?.Property == name ? Definition.Key : null)
            ?? throw new EventSourcingUsageException($"{Definition.StreamType}: PartitionBy({name}) exige que {name} esteja mapeada em .Table(...). Chame PartitionBy depois de Table.");
        return this;
    }

    /// <summary>Liga a reconciliação: detecta mudanças feitas direto no banco a cada <paramref name="every"/>.</summary>
    public EventJournalBuilder<TState, TKey> DetectExternalChanges(TimeSpan every, int batchSize = 5000)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(every, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);
        Definition.ReconcileEvery = every;
        Definition.BatchSize = batchSize;
        return this;
    }

    /// <summary>Faz a carga inicial no startup (idempotente). Em produção, prefira rodar uma vez, controlado.</summary>
    public EventJournalBuilder<TState, TKey> ImportBaselineOnStartup()
    {
        Definition.ImportBaselineOnStartup = true;
        return this;
    }
}

/// <summary>Mapeamento de colunas.</summary>
public sealed class TableMappingBuilder<TState, TKey> where TKey : notnull
{
    private readonly JournalDefinition<TState, TKey> _definition;

    internal TableMappingBuilder(JournalDefinition<TState, TKey> definition) => _definition = definition;

    /// <summary>Chave da tabela: PK GUID com índice, AUTO_INCREMENT ou chave natural única.</summary>
    public TableMappingBuilder<TState, TKey> Key(Expression<Func<TState, TKey>> property, string column)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(column);
        _definition.Key = new ColumnMapping(Member.Name(property), column, typeof(TKey));
        return this;
    }

    /// <summary>Coluna que entra no histórico e na comparação de versões.</summary>
    public TableMappingBuilder<TState, TKey> Column<TProp>(Expression<Func<TState, TProp>> property, string column)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(column);
        _definition._columns.Add(new ColumnMapping(Member.Name(property), column, typeof(TProp)));
        return this;
    }

    /// <summary>Como a exclusão acontece (hoje: física).</summary>
    public TableMappingBuilder<TState, TKey> OnDelete(DeleteMode mode)
    {
        _definition.DeleteMode = mode;
        return this;
    }
}

internal static class Member
{
    public static string Name<T, TProp>(Expression<Func<T, TProp>> expression)
    {
        ArgumentNullException.ThrowIfNull(expression);
        var body = expression.Body is UnaryExpression { NodeType: ExpressionType.Convert } u ? u.Operand : expression.Body;
        return body is MemberExpression { Member: PropertyInfo p }
            ? p.Name
            : throw new EventSourcingUsageException($"Use uma propriedade do estado (x => x.Prop), não '{expression}'.");
    }
}
