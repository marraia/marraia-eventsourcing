namespace Marraia.EventSourcing.Events;

/// <summary>
/// Marca um evento de domínio. Eventos são <c>record</c>s imutáveis, com nome no passado
/// (<c>PaymentAmended</c>, não <c>UpdatePayment</c>), e precisam de <see cref="EventTypeAttribute"/>.
/// </summary>
public interface IDomainEvent;

/// <summary>Evento que carrega o motivo informado por quem fez a mudança (aparece no histórico e na auditoria).</summary>
public interface IHasReason
{
    /// <summary>Motivo da mudança.</summary>
    string? Reason { get; }
}
