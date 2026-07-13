using System.Net.WebSockets;
using MscOpenMp.Protocol;
using Xunit;

public class JoinChatIntegrationTests : IDisposable
{
    readonly MscOpenMp.Server.WsGameServer _server;
    readonly int _port = 18380 + (Environment.ProcessId % 1000);

    public JoinChatIntegrationTests()
    { _server = new(_port, 8); _server.Start(); }
    public void Dispose() => _server.Stop();

    async Task<ClientWebSocket> Connect()
    {
        var ws = new ClientWebSocket();
        await ws.ConnectAsync(new Uri($"ws://127.0.0.1:{_port}/game"), CancellationToken.None);
        return ws;
    }

    static Task SendFrame(ClientWebSocket ws, byte[] frame) =>
        ws.SendAsync(frame, WebSocketMessageType.Binary, true, CancellationToken.None);

    static async Task<(byte type, byte[] payload)> Recv(ClientWebSocket ws)
    {
        var buf = new byte[64 * 1024];
        var r = await ws.ReceiveAsync(buf, new CancellationTokenSource(5000).Token);
        int off = 0;
        Assert.True(Frame.TryDecode(buf, r.Count, ref off, out var t, out var p));
        return (t, p);
    }

    static byte[] HelloFrame(string name) =>
        new Hello { Version = ProtocolInfo.Version, ClientVersion = "0.1.0", Name = name }.Encode();

    [Fact]
    public async Task TwoClients_JoinChatAndRelay()
    {
        var a = await Connect();
        await SendFrame(a, HelloFrame("A"));
        var (ta, pa) = await Recv(a);
        Assert.Equal(MsgType.Welcome, ta);
        Assert.Empty(Welcome.Decode(new PacketReader(pa)).Peers);

        var b = await Connect();
        await SendFrame(b, HelloFrame("B"));
        var (tb, pb) = await Recv(b);
        Assert.Equal(MsgType.Welcome, tb);
        Assert.Equal("A", Welcome.Decode(new PacketReader(pb)).Peers[0].Name);

        var (tj, _) = await Recv(a);
        Assert.Equal(MsgType.PeerJoined, tj);

        await SendFrame(a, new ChatSend { Text = "moro" }.Encode());
        var (tc, pc) = await Recv(b);
        Assert.Equal(MsgType.Chat, tc);
        Assert.Equal("moro", Chat.Decode(new PacketReader(pc)).Text);
        await Recv(a); // drain A's own chat echo

        var payload = new byte[] { 0xCA, 0xFE };
        await SendFrame(a, new Relay { Channel = Channels.ReliableEvent, Payload = payload }.Encode());
        var (tr, pr) = await Recv(b);
        Assert.Equal(MsgType.Relayed, tr);
        var rd = Relayed.Decode(new PacketReader(pr));
        Assert.Equal(1u, rd.FromId);
        Assert.Equal(payload, rd.Payload);
    }

    [Fact]
    public async Task WrongProtocolVersion_GetsReject()
    {
        var ws = await Connect();
        await SendFrame(ws, new Hello { Version = 99, ClientVersion = "0.1.0", Name = "X" }.Encode());
        var (t, _) = await Recv(ws);
        Assert.Equal(MsgType.Reject, t);
    }
}
