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

    private async Task WithTunnelAsync<TState>(TState state, Func<HubLifetimeManager<THub>, TState, CancellationToken, Task> operation,
        CancellationToken token)
    {
        // The operation owns exactly one use until the SDK task settles.
        tunnels?.Enter();
        try
        {
            var manager = persistent ?? (await tunnels!.WaitUntilReadyAsync(token)).Manager;
            await operation(manager, state, token);
        }
        finally
        {
            tunnels?.Release();
        }
    }

    public override Task SendAllAsync(string methodName, object?[] args, CancellationToken cancellationToken) =>
        WithTunnelAsync((methodName, args), static (sdk, state, token) =>
            sdk.SendAllAsync(state.methodName, state.args, token), cancellationToken);

    public override Task SendAllExceptAsync(string methodName, object?[] args, IReadOnlyList<string> excludedConnectionIds, CancellationToken cancellationToken) =>
        WithTunnelAsync((methodName, args, excludedConnectionIds), static (sdk, state, token) =>
            sdk.SendAllExceptAsync(state.methodName, state.args, state.excludedConnectionIds, token), cancellationToken);

    public override Task SendConnectionAsync(string connectionId, string methodName, object?[] args, CancellationToken cancellationToken) =>
        WithTunnelAsync((connectionId, methodName, args), static (sdk, state, token) =>
            sdk.SendConnectionAsync(state.connectionId, state.methodName, state.args, token), cancellationToken);

    public override Task SendConnectionsAsync(IReadOnlyList<string> connectionIds, string methodName, object?[] args, CancellationToken cancellationToken) =>
        WithTunnelAsync((connectionIds, methodName, args), static (sdk, state, token) =>
            sdk.SendConnectionsAsync(state.connectionIds, state.methodName, state.args, token), cancellationToken);

    public override Task SendGroupAsync(string groupName, string methodName, object?[] args, CancellationToken cancellationToken) =>
        WithTunnelAsync((groupName, methodName, args), static (sdk, state, token) =>
            sdk.SendGroupAsync(state.groupName, state.methodName, state.args, token), cancellationToken);

    public override Task SendGroupsAsync(IReadOnlyList<string> groupNames, string methodName, object?[] args, CancellationToken cancellationToken) =>
        WithTunnelAsync((groupNames, methodName, args), static (sdk, state, token) =>
            sdk.SendGroupsAsync(state.groupNames, state.methodName, state.args, token), cancellationToken);

    public override Task SendGroupExceptAsync(string groupName, string methodName, object?[] args, IReadOnlyList<string> excludedConnectionIds, CancellationToken cancellationToken) =>
        WithTunnelAsync((groupName, methodName, args, excludedConnectionIds), static (sdk, state, token) =>
            sdk.SendGroupExceptAsync(state.groupName, state.methodName, state.args, state.excludedConnectionIds, token), cancellationToken);

    public override Task SendUserAsync(string userId, string methodName, object?[] args, CancellationToken cancellationToken) =>
        WithTunnelAsync((userId, methodName, args), static (sdk, state, token) =>
            sdk.SendUserAsync(state.userId, state.methodName, state.args, token), cancellationToken);

    public override Task SendUsersAsync(IReadOnlyList<string> userIds, string methodName, object?[] args, CancellationToken cancellationToken) =>
        WithTunnelAsync((userIds, methodName, args), static (sdk, state, token) =>
            sdk.SendUsersAsync(state.userIds, state.methodName, state.args, token), cancellationToken);

    public override Task AddToGroupAsync(string connectionId, string groupName, CancellationToken cancellationToken) =>
        WithTunnelAsync((connectionId, groupName), static (sdk, state, token) =>
            sdk.AddToGroupAsync(state.connectionId, state.groupName, token), cancellationToken);

    public override Task RemoveFromGroupAsync(string connectionId, string groupName, CancellationToken cancellationToken) =>
        WithTunnelAsync((connectionId, groupName), static (sdk, state, token) =>
            sdk.RemoveFromGroupAsync(state.connectionId, state.groupName, token), cancellationToken);

    public override Task SetConnectionResultAsync(string connectionId, CompletionMessage result) =>
        WithTunnelAsync((connectionId, result), static (sdk, state, token) =>
            sdk.SetConnectionResultAsync(state.connectionId, state.result), CancellationToken.None);

    public override bool TryGetReturnType(string invocationId, [NotNullWhen(true)] out Type? type) => Current.TryGetReturnType(invocationId, out type);
}
