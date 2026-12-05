using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

namespace Marraia.EventSourcing.Serialization;

/// <summary>
/// Opções de JSON <b>congeladas</b> usadas para gravar e ler eventos.
/// </summary>
/// <remarks>
/// <para>
/// O formato gravado é um contrato de longo prazo: eventos escritos hoje precisam ser lidos daqui a anos.
/// Por isso estas opções não dependem dos padrões do System.Text.Json (que podem mudar entre versões do .NET)
/// nem das opções da aplicação. Qualquer mudança aqui quebra compatibilidade e exige um novo <c>schema_version</c>.
/// </para>
/// <list type="bullet">
/// <item>Propriedades em camelCase; campos desconhecidos são ignorados; campo ausente vira <c>null</c>/padrão.</item>
/// <item><c>decimal</c> como número JSON sem expoente e preservando a escala (<c>10.50</c>); a leitura também aceita string.</item>
/// <item><c>DateOnly</c> como <c>yyyy-MM-dd</c>.</item>
/// <item>Instantes (<c>DateTimeOffset</c>, <c>DateTime</c>) em UTC, RFC 3339, com 6 casas (microssegundos, como o <c>DATETIME(6)</c>).</item>
/// <item>Enums como string; o nome pode ser fixado com <c>[JsonStringEnumMemberName]</c>.</item>
/// </list>
/// </remarks>
public static class EventJson
{
    /// <summary>Opções somente leitura. Não as altere: crie uma cópia se precisar de outra configuração.</summary>
    public static JsonSerializerOptions Options { get; } = Create();

    private static JsonSerializerOptions Create()
    {
        var options = new JsonSerializerOptions(JsonSerializerDefaults.General)
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            DictionaryKeyPolicy = null,
            PropertyNameCaseInsensitive = true,
            NumberHandling = JsonNumberHandling.AllowReadingFromString,
            UnmappedMemberHandling = JsonUnmappedMemberHandling.Skip,
            DefaultIgnoreCondition = JsonIgnoreCondition.Never,
            WriteIndented = false,
            Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
            TypeInfoResolver = new DefaultJsonTypeInfoResolver(),
        };
        options.Converters.Add(new JsonStringEnumConverter(namingPolicy: null, allowIntegerValues: false));
        options.Converters.Add(new UtcInstantConverter());
        options.Converters.Add(new UtcDateTimeConverter());
        options.MakeReadOnly();
        return options;
    }
}
