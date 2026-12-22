using System.Text.Json;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using Microsoft.IdentityModel.Tokens;
using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.Azure.SignalR.Management;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Azure.SignalR;
using Soenneker.SignalR.Relay.AspNetCore.Abstract;

namespace Soenneker.SignalR.Relay.AspNetCore;

internal sealed class SignalRRelayConnectionManager(string[] connectionStrings, IHttpClientFactory clients) : ISignalRRelayConnectionManager, IDisposable, IAsyncDisposable
{
    private readonly Dictionary<string, RelayManagementContexts> _contexts = connectionStrings.ToDictionary(endpoint => endpoint,
        endpoint => new RelayManagementContexts(endpoint, new ServiceManagerBuilder().WithOptions(options => options.ConnectionString = endpoint).BuildServiceManager()));


    public async Task<bool> ExistsAsync(string hub, string connectionId, CancellationToken cancellationToken = default) =>
        await FindOwner(hub, connectionId, cancellationToken) is not null;

    public Task AddToGroupAsync(string hub, string connectionId, string group, CancellationToken cancellationToken = default) =>
        OnOwner(hub, connectionId, (connectionId, group), static (context, state, token) =>
            context.Groups.AddToGroupAsync(state.connectionId, state.group, token), false, cancellationToken);

    public Task RemoveFromGroupAsync(string hub, string connectionId, string group, CancellationToken cancellationToken = default) =>
        OnOwner(hub, connectionId, (connectionId, group), static (context, state, token) =>
            context.Groups.RemoveFromGroupAsync(state.connectionId, state.group, token), true, cancellationToken);

    public Task SendAsync(string hub, string connectionId, string method, object?[] arguments, CancellationToken cancellationToken = default) =>
        OnOwner(hub, connectionId, (connectionId, method, arguments), static (context, state, token) =>
            context.Clients.Client(state.connectionId).SendCoreAsync(state.method, state.arguments, token), false, cancellationToken);

    public async Task SendAsync(string hub, string connectionId, string method, object?[] arguments, Guid operationId, CancellationToken cancellationToken = default)
    {
        var owner = await FindOwner(hub, connectionId, cancellationToken) ?? throw new KeyNotFoundException("Connection is offline.");
        await SendOnce(owner, hub, "connections", connectionId, method, arguments, operationId, cancellationToken);
    }

    public Task SendGroupAsync(string hub, string group, string method, object?[] arguments, Guid operationId, CancellationToken cancellationToken = default) =>
        OnAll((manager: this, hub, group, method, arguments, operationId), static (endpoint, state, token) =>
            state.manager.SendOnce(endpoint, state.hub, "groups", state.group, state.method, state.arguments, state.operationId, token), cancellationToken);

    public async Task<T> InvokeAsync<T>(string hub, string connectionId, string method, object?[] arguments, Guid operationId, CancellationToken cancellationToken = default)
    {
        var owner = await FindOwner(hub, connectionId, cancellationToken) ?? throw new KeyNotFoundException("Connection is offline.");
        var frame = await SendOnce(owner, hub, "connections", connectionId, method, arguments, operationId, cancellationToken, invoke: true);
        if (frame.Length == 0 || frame[^1] != 0x1e) throw new InvalidDataException("Invalid client completion frame.");
        using var document = JsonDocument.Parse(frame.AsMemory(0, frame.Length - 1));
        if (document.RootElement.TryGetProperty("error", out var error)) throw new HubException(error.GetString());
        if (!document.RootElement.TryGetProperty("result", out var result)) throw new HubException("Client returned no result.");
        return JsonSerializer.Deserialize<T>(result, JsonSerializerOptions.Web)!;
    }

    private async Task<byte[]> SendOnce(string endpoint, string hub, string audience, string name, string method, object?[] args, Guid operationId, CancellationToken token, bool invoke = false)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(hub);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(method);
        if (operationId == Guid.Empty) throw new ArgumentException("Supply a unique operation ID.", nameof(operationId));
        var origin = _contexts[endpoint].Origin;
        string action = invoke ? ":invoke" : ":send";
        var uri = new Uri(origin, $"api/hubs/{Uri.EscapeDataString(hub.ToLowerInvariant())}/{audience}/{Uri.EscapeDataString(name)}/{action}");
        var jwt = new JsonWebTokenHandler().CreateToken(new SecurityTokenDescriptor
        {
            Audience = $"{origin.Scheme}://{origin.Host}{uri.AbsolutePath}",
            Issuer = "azure-signalr",
            Expires = DateTime.UtcNow.AddMinutes(2),
            SigningCredentials = _contexts[endpoint].Credentials
        });
        using var request = new HttpRequestMessage(HttpMethod.Post, uri);
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", jwt);
        request.Headers.Add("Idempotency-Key", operationId.ToString());
        request.Content = JsonContent.Create(new { target = method, arguments = args });
        using var http = clients.CreateClient("SignalRRelay");
        using var response = await http.SendAsync(request, token);
        if (!response.IsSuccessStatusCode)
            throw new HttpRequestException($"Relay {origin.Authority} returned {(int)response.StatusCode}. Retry with the same operation ID.", null, response.StatusCode);
        return invoke ? await response.Content.ReadAsByteArrayAsync(token) : [];
    }

    public async Task<T> InvokeAsync<T>(string hub, string connectionId, string method, object?[] arguments, CancellationToken cancellationToken = default)
    {
        var owner = await FindOwner(hub, connectionId, cancellationToken) ?? throw new KeyNotFoundException("Connection is offline.");
        return await _contexts[owner].UseAsync(hub, cancellationToken, (connectionId, method, arguments),
            static (context, state, token) => context.Clients.Client(state.connectionId).InvokeCoreAsync<T>(state.method, state.arguments, token));
    }

    private async Task OnOwner<TState>(string hub, string connectionId, TState state, Func<ServiceHubContext, TState, CancellationToken, Task> action,
        bool allowAbsent, CancellationToken token)
    {
        var owner = await FindOwner(hub, connectionId, token);
        if (owner is null)
        {
            if (allowAbsent) return;
            throw new KeyNotFoundException("Connection is offline.");
        }
        await _contexts[owner].UseAsync(hub, token, state, action);
    }

    private async Task<string?> FindOwner(string hub, string id, CancellationToken token)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(hub);
        ArgumentException.ThrowIfNullOrWhiteSpace(id);
        token.ThrowIfCancellationRequested();
        if (connectionStrings.Length == 1)
        {
            var (endpoint, ownsConnection, error) = await ProbeOwner(connectionStrings[0], hub, id, token);
            token.ThrowIfCancellationRequested();
            if (error is not null)
                throw new RelayManagementException([], new Dictionary<Uri, Exception> { [_contexts[endpoint].Origin] = error });
            return ownsConnection ? endpoint : null;
        }

        using var probes = CancellationTokenSource.CreateLinkedTokenSource(token);
        if (connectionStrings.Length == 2)
        {
            var first = ProbeOwner(connectionStrings[0], hub, id, probes.Token);
            var second = ProbeOwner(connectionStrings[1], hub, id, probes.Token);
            try
            {
                // Prefer an already available answer, but never wait behind a stalled replica.
                var ready = first.IsCompleted ? first : second.IsCompleted ? second : await Task.WhenAny(first, second).WaitAsync(token);
                var answer = await ready;
                token.ThrowIfCancellationRequested();
                if (answer.OwnsConnection) return answer.Endpoint;

                var other = await (ready == first ? second : first).WaitAsync(token);
                token.ThrowIfCancellationRequested();
                if (other.OwnsConnection) return other.Endpoint;
                if (answer.Error is not null || other.Error is not null)
                    throw PairFailure(answer.Endpoint, answer.Error, other.Endpoint, other.Error);
                return null;
            }
            finally { probes.Cancel(); }
        }

        var pending = new Task<(string Endpoint, bool OwnsConnection, Exception? Error)>[connectionStrings.Length];
        for (int i = 0; i < pending.Length; i++)
            pending[i] = ProbeOwner(connectionStrings[i], hub, id, probes.Token);

        List<Uri>? checkedOrigins = null;
        Dictionary<Uri, Exception>? failures = null;
        try
        {
            await foreach (var completed in Task.WhenEach(pending).WithCancellation(token))
            {
                var (endpoint, ownsConnection, error) = await completed;
                token.ThrowIfCancellationRequested();
                if (ownsConnection) return endpoint;

                var origin = _contexts[endpoint].Origin;
                if (error is null) (checkedOrigins ??= []).Add(origin);
                else (failures ??= []).Add(origin, error);
            }
        }
        finally
        {
            // Relay-generated connection IDs identify a single owner. A slow replica must not delay delivery there.
            probes.Cancel();
        }

        if (failures is not null) throw new RelayManagementException(checkedOrigins ?? [], failures);
        return null;
    }

    private async Task<(string Endpoint, bool OwnsConnection, Exception? Error)> ProbeOwner(string endpoint, string hub, string id, CancellationToken token)
    {
        try
        {
            var found = await _contexts[endpoint].UseAsync(hub, token, id, static (context, connection, ct) => context.ClientManager.ConnectionExistsAsync(connection, ct));
            return (endpoint, found, null);
        }
        catch (Exception error)
        {
            // The coordinator honors caller cancellation and can stop outstanding probes after a positive answer.
            return (endpoint, false, error);
        }
    }

    private async Task OnAll<TState>(TState state, Func<string, TState, CancellationToken, Task> action, CancellationToken token)
    {
        if (connectionStrings.Length == 1)
        {
            string endpoint = connectionStrings[0];
            try
            {
                await action(endpoint, state, token);
            }
            catch (Exception error) when (!token.IsCancellationRequested)
            {
                throw new RelayManagementException([], new Dictionary<Uri, Exception> { [_contexts[endpoint].Origin] = error });
            }
            return;
        }

        if (connectionStrings.Length == 2)
        {
            var first = TryEndpoint(connectionStrings[0], state, action, token);
            var second = TryEndpoint(connectionStrings[1], state, action, token);
            if (!first.IsCompletedSuccessfully || !second.IsCompletedSuccessfully)
                await Task.WhenAll((Task)first, second);

            var firstError = first.GetAwaiter().GetResult();
            var secondError = second.GetAwaiter().GetResult();
            if (firstError is not null || secondError is not null)
                throw PairFailure(connectionStrings[0], firstError, connectionStrings[1], secondError);
            return;
        }

        var operations = new Task<Exception?>[connectionStrings.Length];
        for (int i = 0; i < operations.Length; i++)
            operations[i] = TryEndpoint(connectionStrings[i], state, action, token);

        // Inspect the completed tasks directly instead of copying their results into another array.
        await Task.WhenAll((Task[])operations);
        Dictionary<Uri, Exception>? failures = null;
        for (int i = 0; i < operations.Length; i++)
        {
            if (operations[i].GetAwaiter().GetResult() is { } error)
                (failures ??= []).Add(_contexts[connectionStrings[i]].Origin, error);
        }

        if (failures is null) return;
        var successful = new List<Uri>(operations.Length - failures.Count);
        for (int i = 0; i < operations.Length; i++)
        {
            if (operations[i].GetAwaiter().GetResult() is null)
                successful.Add(_contexts[connectionStrings[i]].Origin);
        }
        throw new RelayManagementException(successful, failures);
    }

    private RelayManagementException PairFailure(string first, Exception? firstError, string second, Exception? secondError)
    {
        var failed = new Dictionary<Uri, Exception>(2);
        var succeeded = new List<Uri>(1);
        if (firstError is null) succeeded.Add(_contexts[first].Origin);
        else failed.Add(_contexts[first].Origin, firstError);
        if (secondError is null) succeeded.Add(_contexts[second].Origin);
        else failed.Add(_contexts[second].Origin, secondError);
        return new RelayManagementException(succeeded, failed);
    }

    private static async Task<Exception?> TryEndpoint<TState>(string endpoint, TState state, Func<string, TState, CancellationToken, Task> action, CancellationToken token)
    {
        try
        {
            await action(endpoint, state, token);
            return null;
        }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            return error;
        }
    }

    public Task CloseAsync(string hub, string connectionId, string reason, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(hub);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionId);
        return OnAll((manager: this, hub, connectionId, reason), static (endpoint, state, token) =>
            state.manager._contexts[endpoint].UseAsync(state.hub, token, (state.connectionId, state.reason),
                static (context, request, ct) => context.ClientManager.CloseConnectionAsync(request.connectionId, request.reason, ct)), cancellationToken);
    }

    public ValueTask DisposeAsync()
    {
        if (_contexts.Count == 1)
        {
            foreach (var entry in _contexts)
                return entry.Value.DisposeAsync();
        }

        var disposals = new Task[_contexts.Count];
        int index = 0;
        foreach (var entry in _contexts)
            disposals[index++] = entry.Value.DisposeAsync().AsTask();
        return new ValueTask(Task.WhenAll(disposals));
    }

    public void Dispose() => DisposeAsync().AsTask().GetAwaiter().GetResult();
}
