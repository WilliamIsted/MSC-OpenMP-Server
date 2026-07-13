namespace MscOpenMp.Server.Relay
{
    public interface IRelayEvents
    {
        void Send(int peerId, byte[] frame);
        void Disconnect(int peerId);
    }
}
