using Marraia.EventSourcing.Events;

namespace Marraia.EventSourcing.History;

/// <summary>Um campo que mudou entre duas versões. <c>From</c> nulo na primeira versão.</summary>
public sealed record FieldChange(string Field, object? From, object? To);

/// <summary>Uma linha do histórico: o que mudou, quando, quem, de onde e por quê.</summary>
public sealed record HistoryEntry(
    string StreamId,
    long Version,
    ChangeKind Kind,
    string EventType,
    string Source,
    DateTimeOffset OccurredAt,
    string PerformedBy,
    string? CorrelationId,
    string? Reason,
    IReadOnlyList<FieldChange> Changes);

/// <summary>O estado da entidade numa versão.</summary>
public sealed record VersionedState<TState>(long Version, TState? State, bool IsDeleted);

/// <summary>
/// Histórico completo de uma entidade, reconstruído dos eventos: cada versão com o estado e o que mudou.
/// </summary>
public sealed class EntityHistory<TState>
{
    private readonly StateComparer<TState> _comparer;

    internal EntityHistory(string streamType, string streamId, string? partitionKey,
        IReadOnlyList<StoredEvent> events, IReadOnlyList<VersionedState<TState>> versions,
        IReadOnlyList<HistoryEntry> entries, StateComparer<TState> comparer)
    {
        StreamType = streamType;
        StreamId = streamId;
        PartitionKey = partitionKey;
        Events = events;
        Versions = versions;
        Entries = entries;
        _comparer = comparer;
    }

    /// <summary>Tipo da entidade.</summary>
    public string StreamType { get; }
    /// <summary>Identificador.</summary>
    public string StreamId { get; }
    /// <summary>Agrupamento para auditoria.</summary>
    public string? PartitionKey { get; }
    /// <summary>Eventos, em ordem de versão.</summary>
    public IReadOnlyList<StoredEvent> Events { get; }
    /// <summary>Estado em cada versão (índice 0 = versão 1).</summary>
    public IReadOnlyList<VersionedState<TState>> Versions { get; }
    /// <summary>Linhas do histórico, em ordem de versão.</summary>
    public IReadOnlyList<HistoryEntry> Entries { get; }
    /// <summary>Estado na última versão.</summary>
    public VersionedState<TState> Current => Versions[^1];

    /// <summary>O estado numa versão (viagem no tempo).</summary>
    /// <exception cref="ArgumentOutOfRangeException">Versão inexistente.</exception>
    public VersionedState<TState> AtVersion(long version) =>
        version >= 1 && version <= Versions.Count
            ? Versions[(int)version - 1]
            : throw new ArgumentOutOfRangeException(nameof(version), version,
                $"{StreamType} {StreamId}: versões disponíveis de 1 a {Versions.Count}.");

    /// <summary>O que mudou entre duas versões quaisquer.</summary>
    public IReadOnlyList<FieldChange> Diff(long fromVersion, long toVersion)
    {
        var from = AtVersion(fromVersion);
        var to = AtVersion(toVersion);
        return EntityHistoryBuilder.Changes(_comparer, from, to);
    }
}

/// <summary>Monta <see cref="EntityHistory{TState}"/> a partir dos eventos de uma entidade.</summary>
public static class EntityHistoryBuilder
{
    /// <summary>Monta o histórico.</summary>
    /// <param name="events">Eventos de uma única entidade.</param>
    /// <param name="stateOf">Estado depois do evento (no Histórico de eventos, vem da cópia da linha); <c>null</c> mantém o anterior.</param>
    /// <param name="comparer">Comparador de estados.</param>
    public static EntityHistory<TState> Build<TState>(IReadOnlyList<StoredEvent> events, Func<StoredEvent, TState?> stateOf, StateComparer<TState> comparer)
    {
        ArgumentNullException.ThrowIfNull(events);
        ArgumentNullException.ThrowIfNull(stateOf);
        ArgumentNullException.ThrowIfNull(comparer);
        if (events.Count == 0)
            throw new ArgumentException("A entidade não tem eventos.", nameof(events));

        var ordered = events.OrderBy(e => e.Version).ToList();
        var versions = new List<VersionedState<TState>>(ordered.Count);
        var entries = new List<HistoryEntry>(ordered.Count);
        VersionedState<TState>? previous = null;

        foreach (var e in ordered)
        {
            var state = stateOf(e) ?? (previous is null ? default : previous.State);
            var isDeleted = e.Kind switch
            {
                ChangeKind.Deleted => true,
                ChangeKind.Created or ChangeKind.Imported or ChangeKind.Restored => false,
                _ => previous?.IsDeleted ?? false,
            };
            var current = new VersionedState<TState>(e.Version, state, isDeleted);
            entries.Add(new HistoryEntry(
                e.StreamId, e.Version, e.Kind, e.EventType, e.Metadata.Source, e.Metadata.OccurredAt,
                e.Metadata.PerformedBy, e.Metadata.CorrelationId, (e.Data as IHasReason)?.Reason,
                Changes(comparer, previous, current)));
            versions.Add(current);
            previous = current;
        }

        return new EntityHistory<TState>(ordered[0].StreamType, ordered[0].StreamId, ordered[^1].PartitionKey,
            ordered, versions, entries, comparer);
    }

    internal static IReadOnlyList<FieldChange> Changes<TState>(StateComparer<TState> comparer, VersionedState<TState>? from, VersionedState<TState> to)
    {
        var changes = comparer.Compare(from is null ? default : from.State, to.State).ToList();
        if (from is not null && from.IsDeleted != to.IsDeleted)
            changes.Add(new FieldChange("isDeleted", from.IsDeleted, to.IsDeleted));
        return changes;
    }
}
