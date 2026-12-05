using System.Globalization;

namespace Marraia.EventSourcing.Text;

/// <summary>
/// Conversão de valores para texto invariante e de volta. É o formato da cópia da linha (<c>row_image</c>):
/// independente de driver, cultura e fuso.
/// </summary>
public static class InvariantText
{
    /// <summary>Formata um valor vindo do banco. <paramref name="dataTypeName"/> distingue DATE de DATETIME.</summary>
    public static string? Format(object? value, string? dataTypeName = null) => value switch
    {
        null or DBNull => null,
        string s => s,
        Guid g => g.ToString("D"),
        bool b => b ? "1" : "0",
        DateOnly d => d.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
        DateTime dt when IsDateOnly(dataTypeName) => dt.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
        DateTime dt => dt.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture),
        DateTimeOffset dto => dto.UtcDateTime.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture),
        TimeSpan ts => ts.ToString("c", CultureInfo.InvariantCulture),
        TimeOnly t => t.ToString("HH:mm:ss.ffffff", CultureInfo.InvariantCulture),
        byte[] bytes => Convert.ToBase64String(bytes),
        double d => d.ToString("R", CultureInfo.InvariantCulture),
        float f => f.ToString("R", CultureInfo.InvariantCulture),
        Enum e => e.ToString(),
        IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
        _ => value.ToString(),
    };

    /// <summary>Converte o texto para o tipo pedido (aceita <c>Nullable&lt;T&gt;</c> e enums por nome ou número).</summary>
    public static object? Parse(string? text, Type targetType)
    {
        ArgumentNullException.ThrowIfNull(targetType);
        var underlying = Nullable.GetUnderlyingType(targetType);
        if (text is null)
            return underlying is not null || !targetType.IsValueType ? null : Activator.CreateInstance(targetType);

        var type = underlying ?? targetType;
        var c = CultureInfo.InvariantCulture;
        if (type == typeof(string)) return text;
        if (type == typeof(Guid)) return Guid.Parse(text);
        if (type.IsEnum) return Enum.Parse(type, text, ignoreCase: true);
        if (type == typeof(bool)) return text is "1" || text.Equals("true", StringComparison.OrdinalIgnoreCase);
        if (type == typeof(DateOnly)) return DateOnly.ParseExact(text.Length > 10 ? text[..10] : text, "yyyy-MM-dd", c);
        if (type == typeof(DateTime)) return DateTime.SpecifyKind(DateTime.Parse(text, c, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal), DateTimeKind.Utc);
        if (type == typeof(DateTimeOffset)) return new DateTimeOffset(DateTime.SpecifyKind(DateTime.Parse(text, c, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal), DateTimeKind.Utc));
        if (type == typeof(TimeOnly)) return TimeOnly.Parse(text, c);
        if (type == typeof(TimeSpan)) return TimeSpan.Parse(text, c);
        if (type == typeof(byte[])) return Convert.FromBase64String(text);
        return Convert.ChangeType(text, type, c);
    }

    private static bool IsDateOnly(string? dataTypeName) =>
        string.Equals(dataTypeName, "DATE", StringComparison.OrdinalIgnoreCase);
}
