using System.Collections.Generic;
using MscOpenMp.Protocol;

namespace MscOpenMp.Server.Relay
{
    public class RelayCore
    {
        class Peer { public int Id; public string Name; public string ClientVersion; public bool Joined; }

        readonly IRelayEvents _out;
        readonly int _maxPlayers;
        readonly Dictionary<int, Peer> _peers = new();

        public RelayCore(IRelayEvents outbound, int maxPlayers)
        { _out = outbound; _maxPlayers = maxPlayers; }

        public void OnPeerConnected(int peerId)
        { _peers[peerId] = new Peer { Id = peerId }; }

        public void OnPeerDisconnected(int peerId)
        {
            if (!_peers.TryGetValue(peerId, out var p)) return;
            _peers.Remove(peerId);
            if (p.Joined) BroadcastJoined(new MscOpenMp.Protocol.PeerLeft { Id = (uint)peerId }.Encode(), -1);
        }

        public void OnPeerMessage(int peerId, byte[] frame)
        {
            if (!_peers.TryGetValue(peerId, out var p)) return;
            int off = 0;
            if (!MscOpenMp.Protocol.Frame.TryDecode(frame, frame.Length, ref off, out var type, out var payload))
            { Drop(peerId); return; }
            try
            {
                if (!p.Joined) HandleHello(p, type, payload);
                else Handle(p, type, payload);
            }
            catch (System.IO.EndOfStreamException) { Drop(peerId); }
        }

        void HandleHello(Peer p, byte type, byte[] payload)
        {
            if (type != MsgType.Hello) { RejectPeer(p.Id, "expected HELLO"); return; }
            var hello = MscOpenMp.Protocol.Hello.Decode(new MscOpenMp.Protocol.PacketReader(payload));
            if (hello.Version != ProtocolInfo.Version)
            { RejectPeer(p.Id, $"protocol version {ProtocolInfo.Version} required"); return; }
            if (CountJoined() >= _maxPlayers) { RejectPeer(p.Id, "server full"); return; }

            var existing = new List<MscOpenMp.Protocol.PeerInfo>();
            foreach (var kv in _peers)
                if (kv.Value.Joined)
                    existing.Add(new MscOpenMp.Protocol.PeerInfo { Id = (uint)kv.Key, Name = kv.Value.Name, ClientVersion = kv.Value.ClientVersion });

            p.Name = hello.Name; p.ClientVersion = hello.ClientVersion; p.Joined = true;
            _out.Send(p.Id, new MscOpenMp.Protocol.Welcome { PeerId = (uint)p.Id, Peers = existing.ToArray() }.Encode());
            BroadcastJoined(new MscOpenMp.Protocol.PeerJoined { Id = (uint)p.Id, Name = p.Name, ClientVersion = p.ClientVersion }.Encode(), p.Id);
        }

        void Handle(Peer p, byte type, byte[] payload)
        {
            switch (type)
            {
                case MsgType.ChatSend:
                    var chat = MscOpenMp.Protocol.ChatSend.Decode(new MscOpenMp.Protocol.PacketReader(payload));
                    BroadcastJoined(new MscOpenMp.Protocol.Chat { FromId = (uint)p.Id, Text = chat.Text }.Encode(), -1);
                    break;
                case MsgType.Relay:
                    var rel = MscOpenMp.Protocol.Relay.Decode(new MscOpenMp.Protocol.PacketReader(payload));
                    BroadcastJoined(new MscOpenMp.Protocol.Relayed { FromId = (uint)p.Id, Channel = rel.Channel, Payload = rel.Payload }.Encode(), p.Id);
                    break;
                default:
                    break; // unknown types ignored: relay never needs updating for new client features
            }
        }

        int CountJoined()
        { int n = 0; foreach (var kv in _peers) if (kv.Value.Joined) n++; return n; }

        void BroadcastJoined(byte[] frame, int exceptPeerId)
        {
            foreach (var kv in _peers)
                if (kv.Value.Joined && kv.Key != exceptPeerId) _out.Send(kv.Key, frame);
        }

        void RejectPeer(int peerId, string reason)
        { _out.Send(peerId, new MscOpenMp.Protocol.Reject { Reason = reason }.Encode()); Drop(peerId); }

        void Drop(int peerId) { _peers.Remove(peerId); _out.Disconnect(peerId); }
    }
}
