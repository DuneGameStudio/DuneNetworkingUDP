using DuneNetworkingUDP.Protocol;

namespace DuneNetworkingUDP.Tests.Protocol;

public sealed class UdpHeaderCodecTests
{
    [Fact]
    public void Header_RoundTrips_All_Fields()
    {
        Span<byte> buf = stackalloc byte[UdpHeaderCodec.HeaderSize];
        UdpHeaderCodec.WriteHeader(buf, UdpPacketType.DataSequenced, 0x0102_0304_0506_0708UL, 0xDEAD_BEEFU);

        Assert.True(UdpHeaderCodec.TryReadHeader(buf, out UdpPacketType type, out ulong sessionId, out uint seq));
        Assert.Equal(UdpPacketType.DataSequenced, type);
        Assert.Equal(0x0102_0304_0506_0708UL, sessionId);
        Assert.Equal(0xDEAD_BEEFU, seq);
    }

    [Fact]
    public void Header_Rejects_Truncated_Datagram()
    {
        Span<byte> buf = stackalloc byte[UdpHeaderCodec.HeaderSize - 1];
        Assert.False(UdpHeaderCodec.TryReadHeader(buf, out _, out _, out _));
    }

    [Fact]
    public void Hello_RoundTrips_And_Rejects_Undersized_Or_Wrong_Version()
    {
        Span<byte> buf = stackalloc byte[UdpHeaderCodec.MinHelloSize];
        int len = UdpHeaderCodec.WriteHello(buf, 0xCAFE_BABE_1234_5678UL, 1_187);
        Assert.Equal(UdpHeaderCodec.MinHelloSize, len);
        Assert.True(UdpHeaderCodec.TryReadHello(buf, out ulong nonce, out ushort maxPay));
        Assert.Equal(0xCAFE_BABE_1234_5678UL, nonce);
        Assert.Equal((ushort)1_187, maxPay);

        Assert.False(UdpHeaderCodec.TryReadHello(buf[..127], out _, out _));

        buf[UdpHeaderCodec.HeaderSize + 8] = 0xFF;
        Assert.False(UdpHeaderCodec.TryReadHello(buf, out _, out _));

        buf[UdpHeaderCodec.HeaderSize + 8] = UdpHeaderCodec.ProtocolVersion;
        buf[UdpHeaderCodec.HeaderSize + 9] = 0;
        buf[UdpHeaderCodec.HeaderSize + 10] = 0;
        Assert.False(UdpHeaderCodec.TryReadHello(buf, out _, out _));
    }

    [Fact]
    public void CookiePacket_And_Accept_RoundTrip_And_Reject_Wrong_Length()
    {
        Span<byte> tag = stackalloc byte[16];
        for (int i = 0; i < 16; i++)
        {
            tag[i] = (byte)(i + 1);
        }

        Span<byte> cookie = stackalloc byte[UdpHeaderCodec.CookiePacketSize];
        Assert.Equal(43, UdpHeaderCodec.WriteCookiePacket(cookie, UdpPacketType.CookieChallenge, 99UL, 77U, 1_187, tag));
        Assert.True(UdpHeaderCodec.TryReadCookiePacket(cookie, out ulong nonce, out uint bucket, out ushort maxPay, out ReadOnlySpan<byte> outTag));
        Assert.Equal(99UL, nonce);
        Assert.Equal(77U, bucket);
        Assert.Equal((ushort)1_187, maxPay);
        Assert.True(tag.SequenceEqual(outTag));
        Assert.False(UdpHeaderCodec.TryReadCookiePacket(cookie[..42], out _, out _, out _, out _));

        Span<byte> accept = stackalloc byte[UdpHeaderCodec.AcceptPacketSize];
        Assert.Equal(23, UdpHeaderCodec.WriteAccept(accept, 0x1122_3344_5566_7788UL, 99UL, 1_000));
        Assert.True(UdpHeaderCodec.TryReadAccept(accept, out ulong accNonce, out ushort accPay));
        Assert.Equal(99UL, accNonce);
        Assert.Equal((ushort)1_000, accPay);
        Assert.False(UdpHeaderCodec.TryReadAccept(accept[..22], out _, out _));
    }
}
