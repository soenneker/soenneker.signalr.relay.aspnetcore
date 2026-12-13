using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Connections;
using Microsoft.AspNetCore.Routing;
using Microsoft.AspNetCore.Routing.Matching;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Azure.SignalR;
using Microsoft.Azure.SignalR.Common;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Soenneker.SignalR.Relay.AspNetCore;

// One SDK host per active hub. The API owns HTTP, authentication and hub activation.
internal sealed class RelaySdkHost<THub>(IHost host) : IAsyncDisposable where THub : Hub
{
    public HubLifetimeManager<THub> Manager { get; } = host.Services.GetRequiredService<HubLifetimeManager<THub>>();

    public static async Task<RelaySdkHost<THub>> StartAsync(IServiceProvider parent, CancellationToken token)
    {
        // The negotiate route carries dispatcher options, including authentication refresh.
        // Only the transport should start a dispatcher. The API routes refresh requests separately.
        var endpoints = parent.GetRequiredService<EndpointDataSource>().Endpoints;
        var negotiate = endpoints.First(endpoint => endpoint.Metadata.GetMetadata<HubMetadata>()?.HubType == typeof(THub) &&
            endpoint.Metadata.GetMetadata<NegotiateMetadata>() != null);
        var transport = endpoints.First(endpoint =>
            endpoint.Metadata.GetMetadata<HubMetadata>()?.HubType == typeof(THub) &&
            endpoint.Metadata.GetMetadata<NegotiateMetadata>() == null &&
            endpoint.Metadata.GetMetadata<AuthenticationRefreshMetadata>() == null);

        var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { DisableDefaults = true });
        var services = builder.Services;
        services.AddSingleton(parent.GetRequiredService<ILoggerFactory>());
        services.AddRouting();
        services.AddSignalR().AddAzureSignalR();
        foreach (var setup in parent.GetServices<IConfigureOptions<ServiceOptions>>()) services.AddSingleton(setup);
        foreach (var setup in parent.GetServices<IPostConfigureOptions<ServiceOptions>>()) services.AddSingleton(setup);
        services.AddSingleton(parent.GetRequiredService<IUserIdProvider>());
        services.AddSingleton(parent.GetRequiredService<IHubProtocolResolver>());
        services.AddSingleton(parent.GetRequiredService<IOptions<HubOptions>>());
        services.AddSingleton(parent.GetRequiredService<IOptions<HubOptions<THub>>>());
        services.AddSingleton(parent.GetRequiredService<HubConnectionHandler<THub>>());
        services.AddSingleton<EndpointDataSource>(new DefaultEndpointDataSource(negotiate, transport));

        var host = builder.Build();
        try
        {
            await host.StartAsync(token);
            // Run the registered SDK startup pipeline without opening another HTTP listener.
            var pipeline = new ApplicationBuilder(host.Services);
            Action<IApplicationBuilder> configure = _ => { };
            foreach (var filter in host.Services.GetServices<IStartupFilter>().Reverse())
                configure = filter.Configure(configure);
            configure(pipeline);
            var session = new RelaySdkHost<THub>(host);
            await session.WaitForHandshakeAsync(token);
            return session;
        }
        catch
        {
            await StopAsync(host);
            throw;
        }
    }

    private async Task WaitForHandshakeAsync(CancellationToken token)
    {
        // Startup queues the WebSocket handshake. Require a relay acknowledgement before
        // redirecting a client or sending real traffic. Removing a nonexistent member is idempotent.
        var probe = Guid.NewGuid().ToString();
        var delay = 100;
        while (true)
        {
            await Task.Delay(delay, token);
            try
            {
                await Manager.RemoveFromGroupAsync(probe, probe, token).WaitAsync(token);
                return;
            }
            catch (Exception ex) when (ex is AzureSignalRNotConnectedException or FailedWritingMessageToServiceException)
            {
                delay = Math.Min(delay * 2, 2000);
            }
        }
    }

    public async Task HandleAsync(HttpContext context, RouteEndpoint route)
    {
        var candidates = new CandidateSet([route], [context.Request.RouteValues], [0]);
        var original = context.RequestServices;
        var originalEndpoint = context.GetEndpoint();
        await using var scope = host.Services.CreateAsyncScope();
        try
        {
            context.RequestServices = scope.ServiceProvider;
            foreach (var policy in host.Services.GetServices<MatcherPolicy>().OrderBy(p => p.Order))
            {
                if (policy is IEndpointSelectorPolicy selector && selector.AppliesToEndpoints([route]))
                    await selector.ApplyAsync(context, candidates);
            }
            var selected = candidates[0].Endpoint;
            if (!candidates.IsValidCandidate(0) || selected == route)
                throw new InvalidOperationException("The SignalR SDK did not select a relay endpoint.");
            context.SetEndpoint(selected);
            await selected.RequestDelegate!(context);
        }
        finally
        {
            context.SetEndpoint(originalEndpoint);
            context.RequestServices = original;
        }
    }

    public ValueTask DisposeAsync() => StopAsync(host);

    private static async ValueTask StopAsync(IHost instance)
    {
        try { await instance.StopAsync(); }
        finally
        {
            if (instance is IAsyncDisposable asyncDisposable) await asyncDisposable.DisposeAsync();
            else instance.Dispose();
        }
    }
}
