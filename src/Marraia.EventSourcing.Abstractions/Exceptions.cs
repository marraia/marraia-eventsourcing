namespace Marraia.EventSourcing;

/// <summary>Base das exceções da biblioteca.</summary>
public class EventSourcingException : Exception
{
    /// <summary>Cria a exceção.</summary>
    public EventSourcingException(string message) : base(message) { }
    /// <summary>Cria a exceção com causa.</summary>
    public EventSourcingException(string message, Exception innerException) : base(message, innerException) { }
}

/// <summary>A entidade mudou desde a versão que o chamador conhecia. Em APIs, vira 409.</summary>
public sealed class ConcurrencyException : EventSourcingException
{
    /// <summary>Cria a exceção.</summary>
    public ConcurrencyException(string streamType, string streamId, long? expectedVersion, long actualVersion)
        : base($"{streamType} {streamId} está na versão {actualVersion}, mas a versão esperada era {expectedVersion}. Recarregue e tente novamente.")
    {
        StreamType = streamType;
        StreamId = streamId;
        ExpectedVersion = expectedVersion;
        ActualVersion = actualVersion;
    }

    /// <summary>Tipo da entidade.</summary>
    public string StreamType { get; }
    /// <summary>Identificador da entidade.</summary>
    public string StreamId { get; }
    /// <summary>Versão informada pelo chamador.</summary>
    public long? ExpectedVersion { get; }
    /// <summary>Versão atual.</summary>
    public long ActualVersion { get; }
}

/// <summary>A entidade não tem histórico (nem linha na tabela). Em APIs, vira 404.</summary>
public sealed class StreamNotFoundException : EventSourcingException
{
    /// <summary>Cria a exceção.</summary>
    public StreamNotFoundException(string streamType, string streamId)
        : base($"{streamType} {streamId} não encontrado.")
    {
        StreamType = streamType;
        StreamId = streamId;
    }

    /// <summary>Tipo da entidade.</summary>
    public string StreamType { get; }
    /// <summary>Identificador da entidade.</summary>
    public string StreamId { get; }
}

/// <summary>Uso incorreto da biblioteca (ordem das chamadas, falta de transação, configuração). Indica erro de programação.</summary>
public sealed class EventSourcingUsageException : EventSourcingException
{
    /// <summary>Cria a exceção.</summary>
    public EventSourcingUsageException(string message) : base(message) { }
}
