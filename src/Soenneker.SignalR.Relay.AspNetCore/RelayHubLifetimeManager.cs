using Microsoft.AspNetCore.SignalR;
using Microsoft.AspNetCore.SignalR.Protocol;
using Microsoft.Extensions.DependencyInjection;
using Soenneker.SignalR.Relay.AspNetCore.Abstract;
using System.Diagnostics.CodeAnalysis;

namespace Soenneker.SignalR.Relay.AspNetCore;

// Keep application traffic on Microsoft’s multiplexed tunnels. Register result waiters at the relay before invoking clients.
internal sealed class RelayHubLifetimeManager<THub>(
    ISignalRRelayConnectionManager management,
    [FromKeyedServices(typeof(SignalRRelayExtensions))] HubLifetimeManager<THub>? persistent = null,
    RelayHubTunnels<THub>? tunnels = null) : HubLifetimeManager<THub> where THub : Hub
{
    private HubLifetimeManager<THub> Current => persistent ?? tunnels!.Current;

    public override Task<T> InvokeConnectionAsync<T>(string connectionId, string methodName, object?[] args, CancellationToken cancellationToken) =>
        management.InvokeAsync<T>(typeof(THub).Name, connectionId, methodName, args, cancellationToken);

    private static readonly object LeaseKey = new();

    public override async Task OnConnectedAsync(HubConnectionContext connection)
    {
        var lease = tunnels?.Acquire();
        try
        {
            await Current.OnConnectedAsync(connection);
            if (lease != null) connection.Items[LeaseKey] = lease;
        }
        catch
        {
            lease?.Dispose();
            throw;
        }
    }

    public override async Task OnDisconnectedAsync(HubConnectionContext connection)
    {
        try { await Current.OnDisconnectedAsync(connection); }
        finally
        {
            if (connection.Items.Remove(LeaseKey, out var value)) ((IDisposable)value!).Dispose();
        }
    }

    private async Task WithTunnelAsync(Func<HubLifetimeManager<THub>, Task> operation, CancellationToken cancellationToken)
    {
        using var lease = tunnels?.Acquire();
        var manager = persistent ?? (await tunnels!.WaitUntilReadyAsync(cancellationToken)).Manager;
        await operation(manager);
    }

    public override Task SendAllAsync(string methodName, object?[] args, CancellationToken cancellationToken) =>
        WithTunnelAsync(sdk => sdk.SendAllAsync(methodName, args, cancellationToken), cancellationToken);

    public override Task SendAllExceptAsync(string methodName, object?[] args, IReadOnlyList<string> excludedConnectionIds, CancellationToken cancellationToken) =>
        WithTunnelAsync(sdk => sdk.SendAllExceptAsync(methodName, args, excludedConnectionIds, cancellationToken), cancellationToken);

    public override Task SendConnectionAsync(string connectionId, string methodName, object?[] args, CancellationToken cancellationToken) =>
        WithTunnelAsync(sdk => sdk.SendConnectionAsync(connectionId, methodName, args, cancellationToken), cancellationToken);

    public override Task SendConnectionsAsync(IReadOnlyList<string> connectionIds, string methodName, object?[] args, CancellationToken cancellationToken) =>
        WithTunnelAsync(sdk => sdk.SendConnectionsAsync(connectionIds, methodName, args, cancellationToken), cancellationToken);

    public override Task SendGroupAsync(string groupName, string methodName, object?[] args, CancellationToken cancellationToken) =>
        WithTunnelAsync(sdk => sdk.SendGroupAsync(groupName, methodName, args, cancellationToken), cancellationToken);

    public override Task SendGroupsAsync(IReadOnlyList<string> groupNames, string methodName, object?[] args, CancellationToken cancellationToken) =>
        WithTunnelAsync(sdk => sdk.SendGroupsAsync(groupNames, methodName, args, cancellationToken), cancellationToken);

    public override Task SendGroupExceptAsync(string groupName, string methodName, object?[] args, IReadOnlyList<string> excludedConnectionIds, CancellationToken cancellationToken) =>
        WithTunnelAsync(sdk => sdk.SendGroupExceptAsync(groupName, methodName, args, excludedConnectionIds, cancellationToken), cancellationToken);

    public override Task SendUserAsync(string userId, string methodName, object?[] args, CancellationToken cancellationToken) =>
        WithTunnelAsync(sdk => sdk.SendUserAsync(userId, methodName, args, cancellationToken), cancellationToken);

    public override Task SendUsersAsync(IReadOnlyList<string> userIds, string methodName, object?[] args, CancellationToken cancellationToken) =>
        WithTunnelAsync(sdk => sdk.SendUsersAsync(userIds, methodName, args, cancellationToken), cancellationToken);

    public override Task AddToGroupAsync(string connectionId, string groupName, CancellationToken cancellationToken) =>
        WithTunnelAsync(sdk => sdk.AddToGroupAsync(connectionId, groupName, cancellationToken), cancellationToken);

    public override Task RemoveFromGroupAsync(string connectionId, string groupName, CancellationToken cancellationToken) =>
        WithTunnelAsync(sdk => sdk.RemoveFromGroupAsync(connectionId, groupName, cancellationToken), cancellationToken);

    public override Task SetConnectionResultAsync(string connectionId, CompletionMessage result) =>
        WithTunnelAsync(sdk => sdk.SetConnectionResultAsync(connectionId, result), CancellationToken.None);

    public override bool TryGetReturnType(string invocationId, [NotNullWhen(true)] out Type? type) => Current.TryGetReturnType(invocationId, out type);
}
