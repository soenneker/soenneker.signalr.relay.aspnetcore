using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Connections;
using Microsoft.AspNetCore.Routing;
using Microsoft.AspNetCore.Routing.Matching;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.DependencyInjection;
using System.Runtime.CompilerServices;

namespace Soenneker.SignalR.Relay.AspNetCore;

internal sealed class RelayNegotiatePolicy(IServiceProvider services) : MatcherPolicy, IEndpointSelectorPolicy
{
    private readonly ConditionalWeakTable<RouteEndpoint, Endpoint> _endpoints = new();
    public override int Order => 2;

    private static bool Handles(Endpoint endpoint) =>
        endpoint.Metadata.GetMetadata<HubMetadata>() != null &&
        (endpoint.Metadata.GetMetadata<NegotiateMetadata>() != null ||
         endpoint.Metadata.GetMetadata<AuthenticationRefreshMetadata>() != null);

    public bool AppliesToEndpoints(IReadOnlyList<Endpoint> endpoints) => endpoints.Any(Handles);

    public Task ApplyAsync(HttpContext httpContext, CandidateSet candidates)
    {
        for (var i = 0; i < candidates.Count; i++)
        {
            if (candidates[i].Endpoint is RouteEndpoint route && Handles(route))
                candidates.ReplaceEndpoint(i, _endpoints.GetValue(route, Wrap), candidates[i].Values);
        }
        return Task.CompletedTask;
    }

    private Endpoint Wrap(RouteEndpoint route)
    {
        var hub = route.Metadata.GetMetadata<HubMetadata>()!.HubType;
        var tunnels = (IRelayHubTunnels)services.GetRequiredService(typeof(RelayHubTunnels<>).MakeGenericType(hub));
        // Preserve endpoint authorization. Only the authorized request delegate may wake the SDK.
        return new RouteEndpoint(context => tunnels.HandleAsync(context, route),
            route.RoutePattern, route.Order, route.Metadata, route.DisplayName);
    }
}
