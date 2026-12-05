using System.Data.Common;

namespace Marraia.EventSourcing.Relational.EventLog;

/// <summary>Onde está o log: no banco do estado (padrão) ou em outro banco (com fábrica de conexão própria).</summary>
internal sealed class EventLogPlacement(Func<IServiceProvider, DbConnection>? separateFactory)
{
    public static EventLogPlacement SameDatabase => new(null);

    public bool IsSeparate => separateFactory is not null;

    public DbConnection CreateSeparateConnection(IServiceProvider services) =>
        separateFactory is null
            ? throw new InvalidOperationException("O log de eventos está no mesmo banco do estado.")
            : separateFactory(services);
}
