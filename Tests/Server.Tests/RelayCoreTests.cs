using System.Collections.Generic;
using MscOpenMp.Protocol;
using MscOpenMp.Server.Relay;
using Xunit;

class FakeEvents : IRelayEvents
{
    public List<KeyValuePair<int, byte[]>> Sent = new();
    public List<int> Disconnected = new();
    public void Send(int peerId, byte[] frame) => Sent.Add(new(peerId, frame));
    public void Disconnect(int peerId) => Disconnected.Add(peerId);

    public (byte type, byte[] payload) Last(int peerId)
    {
        for (int i = Sent.Count - 1; i >= 0; i--)
            if (Sent[i].Key == peerId)
            {
                int off = 0;
                Frame.TryDecode(Sent[i].Value, Sent[i].Value.Length, ref off, out var t, out var p);
                return (t, p);
            }
        return (0, null);
    }
}

public class RelayCoreTests
{
    static byte[] HelloFrame(string name, byte ver = ProtocolInfo.Version, string cv = "0.1.0") =>
        new Hello { Version = ver, ClientVersion = cv, Name = name }.Encode();

    static (FakeEvents ev, RelayCore r) TwoJoined()
    {
        var ev = new FakeEvents();
        var r = new RelayCore(ev, 8);
        r.OnPeerConnected(1); r.OnPeerMessage(1, HelloFrame("A"));
        r.OnPeerConnected(2); r.OnPeerMessage(2, HelloFrame("B", cv: "0.2.0"));
        return (ev, r);
    }

    [Fact]
    public void Join_SendsWelcomeWithClientVersions_AndNotifiesOthers()
    {
        var (ev, _) = TwoJoined();
        var (t2, p2) = ev.Last(2);
        Assert.Equal(MsgType.Welcome, t2);
        var w = Welcome.Decode(new PacketReader(p2));
        Assert.Equal(2u, w.PeerId);
        Assert.Single(w.Peers);
        Assert.Equal("0.1.0", w.Peers[0].ClientVersion);

        var (t1, p1) = ev.Last(1);
        Assert.Equal(MsgType.PeerJoined, t1);
        Assert.Equal("0.2.0", PeerJoined.Decode(new PacketReader(p1)).ClientVersion);
    }

    [Fact]
    public void VersionMismatch_RejectsAndDisconnects()
    {
        var ev = new FakeEvents();
        var r = new RelayCore(ev, 8);
        r.OnPeerConnected(1); r.OnPeerMessage(1, HelloFrame("A", ver: 99));
        Assert.Equal(MsgType.Reject, ev.Last(1).type);
        Assert.Contains(1, ev.Disconnected);
    }

    [Fact]
    public void ServerFull_Rejects()
    {
        var ev = new FakeEvents();
        var r = new RelayCore(ev, 1);
        r.OnPeerConnected(1); r.OnPeerMessage(1, HelloFrame("A"));
        r.OnPeerConnected(2); r.OnPeerMessage(2, HelloFrame("B"));
        Assert.Equal(MsgType.Reject, ev.Last(2).type);
        Assert.Contains(2, ev.Disconnected);
    }

    [Fact]
    public void Chat_BroadcastsToAllIncludingSender()
    {
        var (ev, r) = TwoJoined();
        ev.Sent.Clear();
        r.OnPeerMessage(1, new ChatSend { Text = "moro" }.Encode());
        foreach (var pid in new[] { 1, 2 })
        {
            var (t, p) = ev.Last(pid);
            Assert.Equal(MsgType.Chat, t);
            var c = Chat.Decode(new PacketReader(p));
            Assert.Equal(1u, c.FromId);
            Assert.Equal("moro", c.Text);
        }
    }

    [Fact]
    public void Relay_RoutesOpaquePayloadToOthersOnly()
    {
        var (ev, r) = TwoJoined();
        ev.Sent.Clear();
        var payload = new byte[] { 0xDE, 0xAD, 0x01 };
        r.OnPeerMessage(1, new Relay { Channel = Channels.StateSnapshot, Payload = payload }.Encode());

        var (t2, p2) = ev.Last(2);
        Assert.Equal(MsgType.Relayed, t2);
        var rd = Relayed.Decode(new PacketReader(p2));
        Assert.Equal(1u, rd.FromId);
        Assert.Equal(Channels.StateSnapshot, rd.Channel);
        Assert.Equal(payload, rd.Payload);           // bytes untouched
        Assert.Equal((byte)0, ev.Last(1).type);      // sender got nothing
    }

    [Fact]
    public void MessageBeforeHello_Rejects()
    {
        var ev = new FakeEvents();
        var r = new RelayCore(ev, 8);
        r.OnPeerConnected(1);
        r.OnPeerMessage(1, new ChatSend { Text = "hi" }.Encode());
        Assert.Equal(MsgType.Reject, ev.Last(1).type);
        Assert.Contains(1, ev.Disconnected);
    }

    [Fact]
    public void Leave_NotifiesRemaining()
    {
        var (ev, r) = TwoJoined();
        ev.Sent.Clear();
        r.OnPeerDisconnected(2);
        var (t, p) = ev.Last(1);
        Assert.Equal(MsgType.PeerLeft, t);
        Assert.Equal(2u, PeerLeft.Decode(new PacketReader(p)).Id);
    }

    [Fact]
    public void MalformedFrame_Disconnects()
    {
        var ev = new FakeEvents();
        var r = new RelayCore(ev, 8);
        r.OnPeerConnected(1);
        r.OnPeerMessage(1, new byte[] { 0x01, 0xFF, 0xFF });
        Assert.Contains(1, ev.Disconnected);
    }
}
