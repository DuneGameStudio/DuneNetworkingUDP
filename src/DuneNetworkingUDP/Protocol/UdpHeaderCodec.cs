using System.Buffers.Binary;

namespace DuneNetworkingUDP.Protocol;

internal static class UdpHeaderCodec
{
    internal const int HeaderSize = 13;
    internal const byte ProtocolVersion = 0x01;

    internal const int MinHelloSize = 128;
    internal const int CookiePayloadSize = 30; // ClientNonce(8) + TimeBucket(4) + NegotiatedMaxPayload(2) + HmacTag(16)
    internal const int CookiePacketSize = HeaderSize + CookiePayloadSize; // 43 B
    internal const int AcceptPayloadSize = 10; // ClientNonce(8) + NegotiatedMaxPayload(2)
    internal const int AcceptPacketSize = HeaderSize + AcceptPayloadSize; // 23 B
    internal const int HeartbeatPacketSize = HeaderSize; // 13 B
    internal const int DisconnectPacketSize = HeaderSize + 1; // 14 B

    internal const uint HeartbeatPingSeq = 0;
    internal const uint HeartbeatPongSeq = 1;

    internal static void WriteHeader(Span<byte> destination, UdpPacketType type, ulong sessionId, uint seq)
    {
        destination[0] = (byte)type;
        BinaryPrimitives.WriteUInt64LittleEndian(destination[1..], sessionId);
        BinaryPrimitives.WriteUInt32LittleEndian(destination[9..], seq);
    }

    internal static bool TryReadHeader(
        ReadOnlySpan<byte> datagram,
        out UdpPacketType type,
        out ulong sessionId,
        out uint seq)
    {
        if (datagram.Length < HeaderSize)
        {
            type = default;
            sessionId = 0;
            seq = 0;
            return false;
        }

        type = (UdpPacketType)datagram[0];
        sessionId = BinaryPrimitives.ReadUInt64LittleEndian(datagram[1..]);
        seq = BinaryPrimitives.ReadUInt32LittleEndian(datagram[9..]);
        return true;
    }

    internal static int WriteHello(Span<byte> destination, ulong clientNonce, ushort clientMaxPayload)
    {
        destination[..MinHelloSize].Clear();
        WriteHeader(destination, UdpPacketType.Hello, sessionId: 0, seq: 0);
        BinaryPrimitives.WriteUInt64LittleEndian(destination[HeaderSize..], clientNonce);
        destination[HeaderSize + 8] = ProtocolVersion;
        BinaryPrimitives.WriteUInt16LittleEndian(destination[(HeaderSize + 9)..], clientMaxPayload);
        return MinHelloSize;
    }

    internal static bool TryReadHello(
        ReadOnlySpan<byte> datagram,
        out ulong clientNonce,
        out ushort clientMaxPayload)
    {
        if (datagram.Length < MinHelloSize ||
            datagram[HeaderSize + 8] != ProtocolVersion)
        {
            clientNonce = 0;
            clientMaxPayload = 0;
            return false;
        }

        clientNonce = BinaryPrimitives.ReadUInt64LittleEndian(datagram[HeaderSize..]);
        clientMaxPayload = BinaryPrimitives.ReadUInt16LittleEndian(datagram[(HeaderSize + 9)..]);
        return clientMaxPayload >= 1;
    }

    internal static int WriteCookiePacket(
        Span<byte> destination,
        UdpPacketType type,
        ulong clientNonce,
        uint timeBucket,
        ushort negotiatedMaxPayload,
        ReadOnlySpan<byte> hmacTag16)
    {
        WriteHeader(destination, type, sessionId: 0, seq: 0);
        BinaryPrimitives.WriteUInt64LittleEndian(destination[HeaderSize..], clientNonce);
        BinaryPrimitives.WriteUInt32LittleEndian(destination[(HeaderSize + 8)..], timeBucket);
        BinaryPrimitives.WriteUInt16LittleEndian(destination[(HeaderSize + 12)..], negotiatedMaxPayload);
        hmacTag16[..16].CopyTo(destination[(HeaderSize + 14)..]);
        return CookiePacketSize;
    }

    internal static bool TryReadCookiePacket(
        ReadOnlySpan<byte> datagram,
        out ulong clientNonce,
        out uint timeBucket,
        out ushort negotiatedMaxPayload,
        out ReadOnlySpan<byte> hmacTag16)
    {
        if (datagram.Length != CookiePacketSize)
        {
            clientNonce = 0;
            timeBucket = 0;
            negotiatedMaxPayload = 0;
            hmacTag16 = default;
            return false;
        }

        clientNonce = BinaryPrimitives.ReadUInt64LittleEndian(datagram[HeaderSize..]);
        timeBucket = BinaryPrimitives.ReadUInt32LittleEndian(datagram[(HeaderSize + 8)..]);
        negotiatedMaxPayload = BinaryPrimitives.ReadUInt16LittleEndian(datagram[(HeaderSize + 12)..]);
        hmacTag16 = datagram.Slice(HeaderSize + 14, 16);
        return negotiatedMaxPayload >= 1;
    }

    internal static int WriteAccept(
        Span<byte> destination,
        ulong sessionId,
        ulong clientNonce,
        ushort negotiatedMaxPayload)
    {
        WriteHeader(destination, UdpPacketType.Accept, sessionId, seq: 0);
        BinaryPrimitives.WriteUInt64LittleEndian(destination[HeaderSize..], clientNonce);
        BinaryPrimitives.WriteUInt16LittleEndian(destination[(HeaderSize + 8)..], negotiatedMaxPayload);
        return AcceptPacketSize;
    }

    internal static bool TryReadAccept(
        ReadOnlySpan<byte> datagram,
        out ulong clientNonce,
        out ushort negotiatedMaxPayload)
    {
        if (datagram.Length != AcceptPacketSize)
        {
            clientNonce = 0;
            negotiatedMaxPayload = 0;
            return false;
        }

        clientNonce = BinaryPrimitives.ReadUInt64LittleEndian(datagram[HeaderSize..]);
        negotiatedMaxPayload = BinaryPrimitives.ReadUInt16LittleEndian(datagram[(HeaderSize + 8)..]);
        return negotiatedMaxPayload >= 1;
    }

    internal static int WriteHeartbeat(Span<byte> destination, ulong sessionId, uint seq)
    {
        WriteHeader(destination, UdpPacketType.Heartbeat, sessionId, seq);
        return HeartbeatPacketSize;
    }

    internal static int WriteDisconnect(Span<byte> destination, ulong sessionId, UdpDisconnectReason reason)
    {
        WriteHeader(destination, UdpPacketType.Disconnect, sessionId, seq: 0);
        destination[HeaderSize] = (byte)reason;
        return DisconnectPacketSize;
    }
}
