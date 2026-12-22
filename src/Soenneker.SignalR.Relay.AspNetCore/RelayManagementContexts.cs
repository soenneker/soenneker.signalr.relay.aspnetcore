using System.Data.Common;
using System.Text;
using Microsoft.Azure.SignalR;
using Microsoft.Azure.SignalR.Management;
using Microsoft.IdentityModel.Tokens;

namespace Soenneker.SignalR.Relay.AspNetCore;

internal sealed class RelayManagementContexts(string endpoint, ServiceManager manager) : IAsyncDisposable
{
    internal Uri Origin { get; } = new ServiceEndpoint(endpoint).ServerEndpoint;

    private readonly Lazy<SigningCredentials> _credentials = new(() =>
    {
        var settings = new DbConnectionStringBuilder { ConnectionString = endpoint };
        var key = new SymmetricSecurityKey(Encoding.UTF8.GetBytes((string)settings["AccessKey"]));
        return new SigningCredentials(key, SecurityAlgorithms.HmacSha256);
    });

    internal SigningCredentials Credentials => _credentials.Value;

    private const int Capacity = 64;
    private readonly Lock _gate = new();
    private readonly Dictionary<string, Task<ServiceHubContext>> _contexts = new(StringComparer.Ordinal);
    private readonly TaskCompletionSource _drained = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _users;
    private Task? _disposal;

    private Task<ServiceHubContext>? Acquire(string hub, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        Task<ServiceHubContext>? shared;
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposal != null, this);
            if (!_contexts.TryGetValue(hub, out shared) || shared.IsFaulted || shared.IsCanceled)
            {
                // Only the caller's wait is cancelable. Other operations may already need this context.
                if (shared != null || _contexts.Count < Capacity)
                    _contexts[hub] = shared = manager.CreateHubContextAsync(hub, CancellationToken.None);
            }
            _users++;
        }
        return shared;
    }

    private void Release()
    {
        lock (_gate)
            if (--_users == 0 && _disposal != null) _drained.TrySetResult();
    }

    public async Task UseAsync<TState>(string hub, CancellationToken token, TState state, Func<ServiceHubContext, TState, CancellationToken, Task> action)
    {
        var shared = Acquire(hub, token);
        try
        {
            if (shared != null)
            {
                await action(await shared.WaitAsync(token).ConfigureAwait(false), state, token).ConfigureAwait(false);
                return;
            }

            // Overflow hubs use a private context so arbitrary names cannot grow the cache.
            await using var temporary = await manager.CreateHubContextAsync(hub, token).ConfigureAwait(false);
            await action(temporary, state, token).ConfigureAwait(false);
        }
        finally { Release(); }
    }

    public async Task<T> UseAsync<TState, T>(string hub, CancellationToken token, TState state, Func<ServiceHubContext, TState, CancellationToken, Task<T>> action)
    {
        var shared = Acquire(hub, token);
        try
        {
            if (shared != null)
                return await action(await shared.WaitAsync(token).ConfigureAwait(false), state, token).ConfigureAwait(false);

            await using var temporary = await manager.CreateHubContextAsync(hub, token).ConfigureAwait(false);
            return await action(temporary, state, token).ConfigureAwait(false);
        }
        finally { Release(); }
    }

    public ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            _disposal ??= DisposeCore();
            if (_users == 0) _drained.TrySetResult();
            return new ValueTask(_disposal);
        }
    }

    private async Task DisposeCore()
    {
        await _drained.Task.ConfigureAwait(false);
        try
        {
            if (_contexts.Count == 0) return;
            if (_contexts.Count == 1)
            {
                foreach (var entry in _contexts)
                    await DisposeContext(entry.Value).ConfigureAwait(false);
                return;
            }

            var disposals = new Task[_contexts.Count];
            int index = 0;
            foreach (var entry in _contexts)
                disposals[index++] = DisposeContext(entry.Value);
            await Task.WhenAll(disposals).ConfigureAwait(false);
        }
        finally
        {
            _contexts.Clear();
            manager.Dispose();
        }
    }

    private static async Task DisposeContext(Task<ServiceHubContext> pending)
    {
        ServiceHubContext context;
        try { context = await pending.ConfigureAwait(false); }
        catch when (pending.IsFaulted || pending.IsCanceled) { return; }
        await context.DisposeAsync().ConfigureAwait(false);
    }
}
