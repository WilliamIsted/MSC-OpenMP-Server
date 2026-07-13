using System.Collections.Concurrent;
using System.Net.WebSockets;
using MscOpenMp.Server.Relay;

namespace MscOpenMp.Server;

public class WsGameServer : IRelayEvents
{
    readonly int _port;
    readonly RelayCore _relay;
    readonly object _lock = new();                       // RelayCore is not thread-safe
    readonly ConcurrentDictionary<int, WebSocket> _sockets = new();
    readonly ConcurrentDictionary<int, SemaphoreSlim> _sendLocks = new();
    WebApplication? _app;
    int _nextPeerId;

    public WsGameServer(int port, int maxPlayers)
    { _port = port; _relay = new RelayCore(this, maxPlayers); }

    public void Start()
    {
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls($"http://0.0.0.0:{_port}");
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        _app = builder.Build();
        _app.UseWebSockets();
        _app.Map("/game", HandleClient);
        _app.StartAsync().GetAwaiter().GetResult();
        Console.WriteLine($"Listening on ws://0.0.0.0:{_port}/game");
    }

    public void Stop() => _app?.StopAsync().GetAwaiter().GetResult();

    async Task HandleClient(HttpContext ctx)
    {
        if (!ctx.WebSockets.IsWebSocketRequest) { ctx.Response.StatusCode = 400; return; }
        using var ws = await ctx.WebSockets.AcceptWebSocketAsync();
        int peerId = Interlocked.Increment(ref _nextPeerId);
        _sockets[peerId] = ws;
        _sendLocks[peerId] = new SemaphoreSlim(1, 1);
        lock (_lock) _relay.OnPeerConnected(peerId);

        var buf = new byte[128 * 1024];
        try
        {
            while (ws.State == WebSocketState.Open)
            {
                int count = 0;
                WebSocketReceiveResult r;
                do
                {
                    r = await ws.ReceiveAsync(new ArraySegment<byte>(buf, count, buf.Length - count), CancellationToken.None);
                    if (r.MessageType == WebSocketMessageType.Close) return;
                    count += r.Count;
                } while (!r.EndOfMessage && count < buf.Length);
                if (!r.EndOfMessage) return; // frame larger than buffer: protocol violation

                var frame = new byte[count];
                Buffer.BlockCopy(buf, 0, frame, 0, count);
                lock (_lock) _relay.OnPeerMessage(peerId, frame);
            }
        }
        catch (WebSocketException) { /* peer vanished */ }
        finally
        {
            _sockets.TryRemove(peerId, out _);
            _sendLocks.TryRemove(peerId, out var sl); sl?.Dispose();
            lock (_lock) _relay.OnPeerDisconnected(peerId);
        }
    }

    // IRelayEvents — called under _lock; sends fire-and-forget, serialized per peer
    public void Send(int peerId, byte[] frame)
    {
        if (!_sockets.TryGetValue(peerId, out var ws) || !_sendLocks.TryGetValue(peerId, out var sl)) return;
        _ = Task.Run(async () =>
        {
            await sl.WaitAsync();
            try { await ws.SendAsync(frame, WebSocketMessageType.Binary, true, CancellationToken.None); }
            catch (Exception) { /* dying socket; receive loop cleans up */ }
            finally { sl.Release(); }
        });
    }

    public void Disconnect(int peerId)
    {
        if (!_sockets.TryGetValue(peerId, out var ws) || !_sendLocks.TryGetValue(peerId, out var sl)) return;
        _ = Task.Run(async () =>
        {
            // Wait for any pending Send (e.g. a Reject frame) to flush before closing,
            // so the close doesn't race ahead of the data on the same WebSocket.
            await sl.WaitAsync();
            try { await ws.CloseAsync(WebSocketCloseStatus.PolicyViolation, "rejected", CancellationToken.None); }
            catch (Exception) { /* dying socket; receive loop cleans up */ }
            finally { sl.Release(); }
        });
    }
}

public static class Program
{
    public static void Main(string[] args)
    {
        int port = ArgInt(args, "--port", 8380);
        int maxPlayers = ArgInt(args, "--max-players", 8);
        var server = new WsGameServer(port, maxPlayers);
        server.Start();
        Thread.Sleep(Timeout.Infinite);
    }

    static int ArgInt(string[] args, string name, int fallback)
    {
        var i = Array.IndexOf(args, name);
        return i >= 0 && i + 1 < args.Length ? int.Parse(args[i + 1]) : fallback;
    }
}
