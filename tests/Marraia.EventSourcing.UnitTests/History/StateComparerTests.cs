using Marraia.EventSourcing.History;

namespace Marraia.EventSourcing.UnitTests.History;

public sealed class StateComparerTests
{
    private sealed record State(decimal Amount, [property: AuditName("desc")] string? Description, [property: AuditIgnore] string? Internal)
    {
        public string Summary => $"{Amount} {Description}";   // calculada: não entra no diff
    }

    [Fact]
    public void Compares_settable_properties_with_audit_names_and_skips_computed_and_ignored_ones()
    {
        var changes = new StateComparer<State>().Compare(new State(10.50m, "a", "x"), new State(20m, "b", "y"));

        Assert.Equal(
            [new FieldChange("amount", 10.50m, 20m), new FieldChange("desc", "a", "b")],
            changes);
    }
}
