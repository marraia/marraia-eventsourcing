using System.Reflection;
using Marraia.EventSourcing.Text;

namespace Marraia.EventSourcing.Relational.Journal;

/// <summary>Monta o estado (record) a partir da cópia da linha, usando o mapeamento coluna → propriedade.</summary>
internal sealed class StateMaterializer<TState, TKey> where TKey : notnull
{
    private readonly Func<IReadOnlyDictionary<string, string?>, TState> _create;

    public StateMaterializer(JournalDefinition<TState, TKey> definition)
    {
        var byProperty = definition.Columns.Append(definition.Key)
            .ToDictionary(c => c.Property, StringComparer.OrdinalIgnoreCase);

        var ctor = typeof(TState).GetConstructors(BindingFlags.Public | BindingFlags.Instance)
            .OrderByDescending(c => c.GetParameters().Length).FirstOrDefault()
            ?? throw new EventSourcingUsageException($"{typeof(TState).Name} precisa de um construtor público.");
        var parameters = ctor.GetParameters();

        if (parameters.Length > 0)
        {
            _create = row => (TState)ctor.Invoke(parameters
                .Select(p => byProperty.TryGetValue(p.Name!, out var map)
                    ? InvariantText.Parse(Value(row, map.Column), p.ParameterType)
                    : (p.HasDefaultValue ? p.DefaultValue : Default(p.ParameterType)))
                .ToArray());
        }
        else
        {
            var setters = typeof(TState).GetProperties()
                .Where(p => p.CanWrite && byProperty.ContainsKey(p.Name))
                .Select(p => (p, byProperty[p.Name].Column)).ToArray();
            _create = row =>
            {
                var state = (TState)ctor.Invoke(null);
                foreach (var (p, column) in setters) p.SetValue(state, InvariantText.Parse(Value(row, column), p.PropertyType));
                return state;
            };
        }
    }

    public TState Create(IReadOnlyDictionary<string, string?> row) => _create(row);

    private static string? Value(IReadOnlyDictionary<string, string?> row, string column) =>
        row.TryGetValue(column, out var v) ? v
        : row.FirstOrDefault(kv => string.Equals(kv.Key, column, StringComparison.OrdinalIgnoreCase)).Value;

    private static object? Default(Type t) => t.IsValueType ? Activator.CreateInstance(t) : null;
}
