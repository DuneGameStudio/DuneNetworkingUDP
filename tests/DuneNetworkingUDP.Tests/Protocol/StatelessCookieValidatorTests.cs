using System.Net;
using DuneNetworkingUDP.Protocol;

namespace DuneNetworkingUDP.Tests.Protocol;

public sealed class StatelessCookieValidatorTests
{
    [Fact]
    public void Cookie_Validates_Current_And_Previous_Bucket_And_Rejects_Tampering_Or_Expiry()
    {
        long ticks = 100_000;
        var validator = new StatelessCookieValidator(rotationMs: 30_000, () => ticks);

        SocketAddress addrA = new IPEndPoint(IPAddress.Loopback, 50000).Serialize();
        SocketAddress addrB = new IPEndPoint(IPAddress.Loopback, 50001).Serialize();
        ReadOnlySpan<byte> bytesA = addrA.Buffer.Span[..addrA.Size];
        ReadOnlySpan<byte> bytesB = addrB.Buffer.Span[..addrB.Size];

        Span<byte> challenge = stackalloc byte[UdpHeaderCodec.CookiePacketSize];
        validator.WriteChallenge(challenge, bytesA, clientNonce: 42UL, negotiatedMaxPayload: 1_187);

        Assert.True(UdpHeaderCodec.TryReadCookiePacket(challenge, out ulong nonce, out uint bucket, out ushort maxPay, out ReadOnlySpan<byte> tag));
        Assert.True(validator.ValidateCookie(bytesA, nonce, bucket, maxPay, tag));

        // Tampered port / nonce / maxPayload / HMAC tag must fail.
        Assert.False(validator.ValidateCookie(bytesB, nonce, bucket, maxPay, tag));
        Assert.False(validator.ValidateCookie(bytesA, nonce + 1, bucket, maxPay, tag));
        Assert.False(validator.ValidateCookie(bytesA, nonce, bucket, (ushort)(maxPay - 1), tag));
        Span<byte> badTag = stackalloc byte[16];
        tag.CopyTo(badTag);
        badTag[0] ^= 0x01;
        Assert.False(validator.ValidateCookie(bytesA, nonce, bucket, maxPay, badTag));

        // Advance 1 bucket: previous bucket cookie still valid.
        ticks += 30_000;
        Assert.True(validator.ValidateCookie(bytesA, nonce, bucket, maxPay, tag));

        // Advance 1 more bucket: now expired.
        ticks += 30_000;
        Assert.False(validator.ValidateCookie(bytesA, nonce, bucket, maxPay, tag));

        // Long idle jump invalidates previous secret completely.
        validator.WriteChallenge(challenge, bytesA, clientNonce: 99UL, negotiatedMaxPayload: 1_187);
        Assert.True(UdpHeaderCodec.TryReadCookiePacket(challenge, out ulong nonce2, out uint bucket2, out ushort maxPay2, out ReadOnlySpan<byte> tag2));
        ticks += 150_000;
        Assert.False(validator.ValidateCookie(bytesA, nonce2, bucket2, maxPay2, tag2));
    }

    [Fact]
    public void Cookie_Write_And_Validate_Allocate_Zero_Bytes()
    {
        var validator = new StatelessCookieValidator(rotationMs: 30_000);
        SocketAddress addr = new IPEndPoint(IPAddress.Loopback, 40000).Serialize();
        ReadOnlySpan<byte> addrBytes = addr.Buffer.Span[..addr.Size];
        Span<byte> challenge = stackalloc byte[UdpHeaderCodec.CookiePacketSize];

        for (int i = 0; i < 100; i++)
        {
            validator.WriteChallenge(challenge, addrBytes, (ulong)(i + 1), 1_187);
            UdpHeaderCodec.TryReadCookiePacket(challenge, out ulong n, out uint b, out ushort m, out ReadOnlySpan<byte> t);
            Assert.True(validator.ValidateCookie(addrBytes, n, b, m, t));
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 10_000; i++)
        {
            validator.WriteChallenge(challenge, addrBytes, (ulong)(i + 1), 1_187);
            UdpHeaderCodec.TryReadCookiePacket(challenge, out ulong n, out uint b, out ushort m, out ReadOnlySpan<byte> t);
            if (!validator.ValidateCookie(addrBytes, n, b, m, t))
            {
                Assert.Fail("Valid cookie unexpectedly failed.");
            }
        }

        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        Assert.Equal(0L, allocated);
    }
}
