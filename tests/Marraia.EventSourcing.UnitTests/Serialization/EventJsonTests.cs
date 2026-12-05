using System.Text.Json;
using System.Text.Json.Serialization;
using Marraia.EventSourcing.Serialization;

namespace Marraia.EventSourcing.UnitTests.Serialization;

/// <summary>
/// Testes "golden": fixam byte a byte o formato gravado. Se um destes quebrar, a mudança afeta
/// eventos já gravados em produção e precisa de um novo schema_version + upcaster, não de ajuste no teste.
/// </summary>
public class EventJsonTests
{
    public enum PaymentMethod
    {
        Pix,
        [JsonStringEnumMemberName("credit-card")] CreditCard,
    }

    public sealed record Sample(
        Guid Id, decimal Amount, DateOnly PaymentDate, DateTimeOffset OccurredAt,
        PaymentMethod Method, string? Description);

    private static readonly Guid Id = Guid.Parse("0b7e3c10-0000-4000-8000-000000000001");

    [Fact]
    public void Formato_gravado_esta_congelado()
    {
        var sample = new Sample(Id, 10.50m, new DateOnly(2026, 11, 5),
            new DateTimeOffset(2026, 12, 4, 22, 30, 15, 123, TimeSpan.FromHours(-3)).AddTicks(4567),
            PaymentMethod.CreditCard, "Aluguel \"novembro\" – ç");

        var json = JsonSerializer.Serialize(sample, EventJson.Options);

        Assert.Equal(
            """{"id":"0b7e3c10-0000-4000-8000-000000000001","amount":10.50,"paymentDate":"2026-11-05","occurredAt":"2026-12-05T01:30:15.123456Z","method":"credit-card","description":"Aluguel \"novembro\" – ç"}""",
            json);
    }

    [Theory]
    [InlineData("0.10", "0.10")]
    [InlineData("1000000.00", "1000000.00")]
    [InlineData("79228162514264337593543950335", "79228162514264337593543950335")]
    [InlineData("0.0000001", "0.0000001")]
    public void Decimal_preserva_escala_e_nao_usa_expoente(string input, string expected)
    {
        var value = decimal.Parse(input, System.Globalization.CultureInfo.InvariantCulture);
        Assert.Equal(expected, JsonSerializer.Serialize(value, EventJson.Options));
    }

    [Fact]
    public void Decimal_le_numero_ou_string_sem_perda()
    {
        Assert.Equal(10.50m, JsonSerializer.Deserialize<decimal>("10.50", EventJson.Options));
        Assert.Equal(10.50m, JsonSerializer.Deserialize<decimal>("\"10.50\"", EventJson.Options));
        Assert.Equal("10.50", JsonSerializer.Deserialize<decimal>("\"10.50\"", EventJson.Options)
            .ToString(System.Globalization.CultureInfo.InvariantCulture));
    }

    [Fact]
    public void Campo_desconhecido_e_ignorado_e_campo_ausente_vira_null()
    {
        var sample = JsonSerializer.Deserialize<Sample>(
            """{"id":"0b7e3c10-0000-4000-8000-000000000001","amount":1,"paymentDate":"2026-01-01","occurredAt":"2026-01-01T00:00:00.000000Z","method":"pix","campoNovo":42}""",
            EventJson.Options)!;

        Assert.Null(sample.Description);
        Assert.Equal(PaymentMethod.Pix, sample.Method);
    }

    [Fact]
    public void Enum_numerico_e_rejeitado()
        => Assert.Throws<JsonException>(() => JsonSerializer.Deserialize<PaymentMethod>("1", EventJson.Options));

    [Fact]
    public void DateTime_sem_kind_e_rejeitado()
        => Assert.Throws<JsonException>(() =>
            JsonSerializer.Serialize(new DateTime(2026, 1, 1), EventJson.Options));

    [Fact]
    public void Opcoes_sao_somente_leitura()
        => Assert.Throws<InvalidOperationException>(() => EventJson.Options.WriteIndented = true);
}
