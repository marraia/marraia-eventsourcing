using System.Reflection;
using System.Text.Json;

namespace Marraia.EventSourcing.History;

/// <summary>
/// Compara dois estados campo a campo, por reflexão (em cache). Nome do campo: <see cref="AuditNameAttribute"/> ou
/// a propriedade em camelCase. Campos com <see cref="AuditIgnoreAttribute"/> ou passados em <c>ignore</c> ficam de fora, assim
/// como propriedades calculadas (sem set/init): são derivadas de outros campos e só duplicariam a mudança.
/// </summary>
public sealed class StateComparer<TState>
{
    private readonly (string Name, Func<TState, object?> Get)[] _fields;

    /// <summary>Cria o comparador.</summary>
    /// <param name="ignore">Propriedades a ignorar (ex.: a chave e o agrupamento, que não mudam).</param>
    public StateComparer(IEnumerable<string>? ignore = null)
    {
        var ignored = new HashSet<string>(ignore ?? [], StringComparer.Ordinal);
        var ctorParams = typeof(TState).GetConstructors().SelectMany(c => c.GetParameters())
            .Where(p => p.Name is not null).GroupBy(p => p.Name!, StringComparer.OrdinalIgnoreCase)
            .ToDictionary(g => g.Key, g => g.First(), StringComparer.OrdinalIgnoreCase);

        _fields = typeof(TState).GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .Where(p => p.CanRead && p.CanWrite && p.GetIndexParameters().Length == 0 && !ignored.Contains(p.Name))
            .Where(p => !Has<AuditIgnoreAttribute>(p, ctorParams))
            .Select(p => (Name(p, ctorParams), (Func<TState, object?>)(s => p.GetValue(s))))
            .ToArray();
    }

    /// <summary>Campos que mudaram de <paramref name="from"/> (nulo = não existia) para <paramref name="to"/>.</summary>
    public IEnumerable<FieldChange> Compare(TState? from, TState? to)
    {
        foreach (var (name, get) in _fields)
        {
            var a = from is null ? null : get(from);
            var b = to is null ? null : get(to);
            if (!Equals(a, b))
                yield return new FieldChange(name, a, b);
        }
    }

    private static string Name(PropertyInfo p, Dictionary<string, ParameterInfo> ctorParams) =>
        p.GetCustomAttribute<AuditNameAttribute>()?.Name
        ?? (ctorParams.TryGetValue(p.Name, out var param) ? param.GetCustomAttribute<AuditNameAttribute>()?.Name : null)
        ?? JsonNamingPolicy.CamelCase.ConvertName(p.Name);

    private static bool Has<T>(PropertyInfo p, Dictionary<string, ParameterInfo> ctorParams) where T : Attribute =>
        p.GetCustomAttribute<T>() is not null
        || (ctorParams.TryGetValue(p.Name, out var param) && param.GetCustomAttribute<T>() is not null);
}
