using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Connections;
using Microsoft.AspNetCore.Routing;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System.Diagnostics;

namespace Soenneker.SignalR.Relay.AspNetCore;

internal sealed class RelayHubTunnels<THub>(IServiceProvider services, SignalRRelayOptions options,
    IHostApplicationLifetime lifetime, ILogger<RelayHubTunnels<THub>> logger) : IRelayHubTunnels, IAsyncDisposable where THub : Hub
{
    private readonly Lock _gate = new();
    private readonly TimeSpan _idle = options.TunnelIdleTimeout!.Value;
    private readonly CancellationTokenSource _shutdown = CancellationTokenSource.CreateLinkedTokenSource(lifetime.ApplicationStopping);
    private Task<RelaySdkHost<THub>>? _session;
    private Task _closing = Task.CompletedTask;
    private Timer? _timer;
    private int _users;
    private long _released;
    private long? _redirect;
    private bool _disposed;

    public HubLifetimeManager<THub> Current
    {
        get
        {
            lock (_gate)
                return _session is { IsCompletedSuccessfully: true } ? _session.Result.Manager :
                    throw new InvalidOperationException("No active SignalR relay host.");
        }
    }

    public IDisposable Acquire()
    {
        Enter();
        return new RelayTunnelLease(Release);
    }

    internal void Enter()
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            _shutdown.Token.ThrowIfCancellationRequested();
            _users++;
        }
    }

    internal void Release()
    {
        lock (_gate)
        {
            if (--_users != 0 || _disposed) return;
            _released = Stopwatch.GetTimestamp();
            if (_timer == null)
            {
                using var flow = ExecutionContext.IsFlowSuppressed() ? default : ExecutionContext.SuppressFlow();
                _timer = new Timer(_ => Expire());
            }
            Schedule(_idle);
        }
    }

    private void Schedule(TimeSpan delay) =>
        _timer!.Change(TimeSpan.FromMilliseconds(Math.Clamp(delay.TotalMilliseconds, 1, int.MaxValue)), Timeout.InfiniteTimeSpan);

    private void Expire()
    {
        lock (_gate)
        {
            if (_disposed || _users != 0 || _session == null) return;
            var remaining = _idle - Stopwatch.GetElapsedTime(_released);
            if (_redirect is long sent)
            {
                var grace = TimeSpan.FromSeconds(15) - Stopwatch.GetElapsedTime(sent);
                if (grace > remaining) remaining = grace;
            }
            if (remaining > TimeSpan.Zero) Schedule(remaining);
            else Close();
        }
    }

    // Never overlap dispatchers, even if another request arrives while shutdown is in flight.
    private void Close()
    {
        if (_session is not { } session) return;
        _session = null;
        _redirect = null;
        _closing = Task.Run(async () =>
        {
            RelaySdkHost<THub> host;
            try { host = await session; }
            catch { return; } // Failed startup already disposed the host.
            try { await host.DisposeAsync(); }
            catch (Exception ex) { logger.LogError(ex, "Could not stop relay for {Hub}", typeof(THub).Name); }
        });
    }

    public Task<RelaySdkHost<THub>> WaitUntilReadyAsync(CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_session == null || _session.IsFaulted || _session.IsCanceled)
            {
                var closing = _closing;
                var stopping = _shutdown.Token;
                // Startup belongs to all waiters, independently of any one HTTP request.
                using var flow = ExecutionContext.IsFlowSuppressed() ? default : ExecutionContext.SuppressFlow();
                _session = Task.Run(async () =>
                {
                    await closing;
                    using var deadline = CancellationTokenSource.CreateLinkedTokenSource(stopping);
                    deadline.CancelAfter(TimeSpan.FromMinutes(1));
                    return await RelaySdkHost<THub>.StartAsync(services, deadline.Token);
                });
            }
            return _session.WaitAsync(token);
        }
    }

    public async Task HandleAsync(HttpContext context, RouteEndpoint route)
    {
        using var lease = Acquire();
        RelaySdkHost<THub> host;
        try { host = await WaitUntilReadyAsync(context.RequestAborted); }
        catch (OperationCanceledException) when (!context.RequestAborted.IsCancellationRequested)
        {
            context.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
            return;
        }
        await host.HandleAsync(context, route);
        if (context.Response.StatusCode == StatusCodes.Status200OK && route.Metadata.GetMetadata<NegotiateMetadata>() != null)
        {
            lock (_gate) _redirect = Stopwatch.GetTimestamp();
        }
    }

    public async ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            if (_disposed) return;
            _disposed = true;
            _timer?.Dispose();
            Close();
        }
        await _shutdown.CancelAsync();
        await _closing;
        _shutdown.Dispose();
    }
}
