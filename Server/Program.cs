using System.Collections.Concurrent;
using System.Net.WebSockets;
using System.Threading.Channels;
using MscOpenMp.Server.Relay;

namespace MscOpenMp.Server;

public class WsGameServer : IRelayEvents
{
    // Per-peer sequential outbound queue: preserves exact Send() call order and lets
    // Disconnect() request a close that only happens after all queued frames flush.
    sealed class OutboundQueue
    {
        public readonly Channel<byte[]> Channel = System.Threading.Channels.Channel.CreateUnbounded<byte[]>(
            new UnboundedChannelOptions { SingleReader = true, SingleWriter = false });
        public volatile bool CloseOnDrain;
    }

    readonly int _port;
    readonly RelayCore _relay;
    readonly object _lock = new();                       // RelayCore is not thread-safe
    readonly ConcurrentDictionary<int, WebSocket> _sockets = new();
    readonly ConcurrentDictionary<int, OutboundQueue> _queues = new();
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
        var queue = new OutboundQueue();
        _queues[peerId] = queue;
        _ = RunOutboundQueue(peerId, ws, queue);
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
            // Peer is gone (socket dying or already closed): complete the queue without
            // requesting a close — the consumer must not attempt to close an already-dead socket.
            if (_queues.TryRemove(peerId, out var deadQueue)) deadQueue.Channel.Writer.TryComplete();
            lock (_lock) _relay.OnPeerDisconnected(peerId);
        }
    }

    // Single long-running consumer per peer: reads queued frames sequentially so that
    // Send() call order is preserved exactly, and drains fully before any requested close.
    static async Task RunOutboundQueue(int peerId, WebSocket ws, OutboundQueue queue)
    {
        try
        {
            await foreach (var frame in queue.Channel.Reader.ReadAllAsync())
            {
                try { await ws.SendAsync(frame, WebSocketMessageType.Binary, true, CancellationToken.None); }
                catch (Exception) { /* dying socket; receive loop cleans up */ }
            }
        }
        catch (Exception) { /* channel/reader failure; nothing more to do */ }

        if (queue.CloseOnDrain)
        {
            try { await ws.CloseAsync(WebSocketCloseStatus.PolicyViolation, "rejected", CancellationToken.None); }
            catch (Exception) { /* already closing/closed, or dying socket */ }
        }
    }

    // IRelayEvents — called under _lock; enqueue is non-blocking and preserves call order
    public void Send(int peerId, byte[] frame)
    {
        if (_queues.TryGetValue(peerId, out var queue)) queue.Channel.Writer.TryWrite(frame);
    }

    public void Disconnect(int peerId)
    {
        // Mark close-on-drain, then complete the writer: the consumer finishes flushing any
        // already-queued frames (e.g. a Reject) before closing the socket, deterministically.
        if (_queues.TryGetValue(peerId, out var queue))
        {
            queue.CloseOnDrain = true;
            queue.Channel.Writer.TryComplete();
        }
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
