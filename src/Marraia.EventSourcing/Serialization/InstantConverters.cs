using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Marraia.EventSourcing.Serialization;

/// <summary>Instantes sempre em UTC, truncados em microssegundos, no formato <c>yyyy-MM-ddTHH:mm:ss.ffffffZ</c>.</summary>
internal static class Instant
{
    internal const string Format = "yyyy-MM-dd'T'HH:mm:ss.ffffff'Z'";

    internal static DateTimeOffset Normalize(DateTimeOffset value)
    {
        var utc = value.ToUniversalTime();
        return new DateTimeOffset(utc.Ticks - (utc.Ticks % 10), TimeSpan.Zero);
    }

    internal static DateTimeOffset Parse(ref Utf8JsonReader reader)
    {
        var text = reader.GetString() ?? throw new JsonException("Instante nulo.");
        return Normalize(DateTimeOffset.Parse(text, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal));
    }
}

internal sealed class UtcInstantConverter : JsonConverter<DateTimeOffset>
{
    public override DateTimeOffset Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
        => Instant.Parse(ref reader);

    public override void Write(Utf8JsonWriter writer, DateTimeOffset value, JsonSerializerOptions options)
        => writer.WriteStringValue(Instant.Normalize(value).ToString(Instant.Format, CultureInfo.InvariantCulture));
}

internal sealed class UtcDateTimeConverter : JsonConverter<DateTime>
{
    public override DateTime Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
        => Instant.Parse(ref reader).UtcDateTime;

    public override void Write(Utf8JsonWriter writer, DateTime value, JsonSerializerOptions options)
    {
        if (value.Kind == DateTimeKind.Unspecified)
            throw new JsonException("DateTime sem Kind em evento: use DateTimeOffset ou DateTime UTC.");
        writer.WriteStringValue(Instant.Normalize(new DateTimeOffset(value.ToUniversalTime()))
            .ToString(Instant.Format, CultureInfo.InvariantCulture));
    }
}
