namespace DuneNetworkingUDP.Protocol;

internal enum UdpPacketType : byte
{
    Hello = 0x01,
    CookieChallenge = 0x02,
    HelloWithCookie = 0x03,
    Accept = 0x04,
    DataUnreliable = 0x05,
    DataSequenced = 0x06,
    Heartbeat = 0x07,
    Disconnect = 0x08,
}
