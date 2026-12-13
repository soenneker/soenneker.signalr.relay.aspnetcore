using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;

namespace Soenneker.SignalR.Relay.AspNetCore;

internal interface IRelayHubTunnels
{
    Task HandleAsync(HttpContext context, RouteEndpoint route);
}
