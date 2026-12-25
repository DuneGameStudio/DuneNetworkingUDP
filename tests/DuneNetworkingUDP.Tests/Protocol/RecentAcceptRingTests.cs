using System.Net;
using DuneNetworkingUDP.Protocol;

namespace DuneNetworkingUDP.Tests.Protocol;

public sealed class RecentAcceptRingTests
{
    [Fact]
    public void ExactMatch_PortAndIpIsolation_HighCapacity_And_Expiry()
    {
        var ring = new RecentAcceptRing(capacity: 512);
        Assert.Equal(512, ring.Capacity);

        SocketAddress addr1 = new IPEndPoint(IPAddress.Loopback, 40001).Serialize();
        SocketAddress addr2 = new IPEndPoint(IPAddress.Loopback, 40002).Serialize();
        SocketAddress addrV6 = new IPEndPoint(IPAddress.IPv6Loopback, 40001).Serialize();

        ReadOnlySpan<byte> b1 = addr1.Buffer.Span[..addr1.Size];
        ReadOnlySpan<byte> b2 = addr2.Buffer.Span[..addr2.Size];
        ReadOnlySpan<byte> b6 = addrV6.Buffer.Span[..addrV6.Size];

        ring.Record(b1, clientNonce: 100UL, sessionId: 500UL, negotiatedMaxPayload: 1_187, slotIndex: 3, generation: 7, nowTicks: 0, expiresTicks: 1_000);

        Assert.True(ring.TryFind(b1, 100UL, nowTicks: 999, out ulong sid, out ushort maxPay, out int slot, out uint gen));
        Assert.Equal(500UL, sid);
        Assert.Equal((ushort)1_187, maxPay);
        Assert.Equal(3, slot);
        Assert.Equal(7U, gen);

        // Exact expiry boundary (now == expiresTicks) must NOT match.
        Assert.False(ring.TryFind(b1, 100UL, nowTicks: 1_000, out _, out _, out _, out _));

        // Different port, IP family, or nonce must NOT collide.
        Assert.False(ring.TryFind(b2, 100UL, nowTicks: 500, out _, out _, out _, out _));
        Assert.False(ring.TryFind(b6, 100UL, nowTicks: 500, out _, out _, out _, out _));
        Assert.False(ring.TryFind(b1, 101UL, nowTicks: 500, out _, out _, out _, out _));

        // Oversized (> 32 B) address safely ignored without throwing.
        ReadOnlySpan<byte> oversized = new byte[40];
        ring.Record(oversized, 1UL, 1UL, 100, 0, 1, 0, 5_000);
        Assert.False(ring.TryFind(oversized, 1UL, 100, out _, out _, out _, out _));

        // Record 150 distinct handshakes (well past old 64-entry limit) and verify high retention.
        int retained = 0;
        for (int i = 1; i <= 150; i++)
        {
            ring.Record(b1, clientNonce: (ulong)(1_000 + i), sessionId: (ulong)(2_000 + i), 1_000, i % 16, 1, nowTicks: 100, expiresTicks: 10_000);
        }

        for (int i = 1; i <= 150; i++)
        {
            if (ring.TryFind(b1, (ulong)(1_000 + i), nowTicks: 500, out ulong foundSid, out _, out _, out _) &&
                foundSid == (ulong)(2_000 + i))
            {
                retained++;
            }
        }

        Assert.True(retained >= 145, $"Expected >= 145/150 entries retained in 512-slot 4-way cache, got {retained}");
    }

    [Fact]
    public void TryFind_And_Record_Allocate_Zero_Bytes()
    {
        var ring = new RecentAcceptRing(capacity: 1_024);
        SocketAddress addr = new IPEndPoint(IPAddress.Loopback, 41234).Serialize();
        ReadOnlySpan<byte> bytes = addr.Buffer.Span[..addr.Size];

        for (int i = 0; i < 64; i++)
        {
            ring.Record(bytes, (ulong)i, (ulong)(i + 1), 1_187, 0, 1, nowTicks: 0, expiresTicks: 100_000);
            Assert.True(ring.TryFind(bytes, (ulong)i, 10, out _, out _, out _, out _));
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 20_000; i++)
        {
            ring.Record(bytes, (ulong)i, (ulong)(i + 1), 1_187, 0, 1, nowTicks: 5, expiresTicks: 100_000);
            if (!ring.TryFind(bytes, (ulong)i, 10, out _, out _, out _, out _))
            {
                Assert.Fail("Entry missing.");
            }
        }

        Assert.Equal(0L, GC.GetAllocatedBytesForCurrentThread() - before);
    }
}
