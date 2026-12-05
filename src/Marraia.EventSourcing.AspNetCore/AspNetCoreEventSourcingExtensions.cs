using System.Diagnostics;
using System.Security.Claims;
using Marraia.EventSourcing.DependencyInjection;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace Marraia.EventSourcing.AspNetCore;

/// <summary>Como identificar o autor nas requisições.</summary>
public sealed class AspNetCoreEventContextOptions
{
    /// <summary>
    /// Header com o usuário (ex.: <c>X-User-Id</c>), útil atrás de um gateway que já autenticou. Se vazio ou ausente,
    /// usa o usuário autenticado (<c>Identity.Name</c> ou claim <c>sub</c>).
    /// </summary>
    public string? PerformedByHeader { get; set; }

    /// <summary>Autor quando não há usuário.</summary>
    public string Anonymous { get; set; } = "anonymous";

    /// <summary>Origem gravada nos eventos.</summary>
    public string Source { get; set; } = EventSources.Api;
}

/// <summary>Autor e correlação a partir da requisição HTTP atual.</summary>
public sealed class HttpContextEventContextProvider(IHttpContextAccessor accessor, IOptions<AspNetCoreEventContextOptions> options) : IEventContextProvider
{
    /// <inheritdoc />
    public EventContext GetCurrent()
    {
        var o = options.Value;
        var http = accessor.HttpContext;
        var performedBy = (o.PerformedByHeader is { Length: > 0 } header ? http?.Request.Headers[header].ToString() : null) is { Length: > 0 } fromHeader
            ? fromHeader
            : http?.User.Identity?.Name ?? http?.User.FindFirstValue("sub") ?? o.Anonymous;
        var correlation = Activity.Current?.TraceId.ToString() ?? http?.TraceIdentifier ?? Guid.NewGuid().ToString("N");
        return new EventContext(performedBy, correlation, null, o.Source);
    }
}

/// <summary>Registro da integração com ASP.NET Core.</summary>
public static class AspNetCoreEventSourcingExtensions
{
    /// <summary>Preenche autor e correlação dos eventos a partir da requisição.</summary>
    public static EventSourcingBuilder UseAspNetCoreContext(this EventSourcingBuilder builder, Action<AspNetCoreEventContextOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.AddHttpContextAccessor();
        builder.Services.Configure(configure ?? (_ => { }));
        return builder.UseEventContextProvider<HttpContextEventContextProvider>();
    }
}
