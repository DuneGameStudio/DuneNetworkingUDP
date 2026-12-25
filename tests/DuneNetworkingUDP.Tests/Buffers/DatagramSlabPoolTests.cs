using System.Runtime.CompilerServices;
using DuneNetworkingUDP.Buffers;

namespace DuneNetworkingUDP.Tests.Buffers;

public sealed class DatagramSlabPoolTests
{
    [Fact]
    public void Rent_Lease_Mutate_And_Dispose_Returns_Slot()
    {
        var pool = new DatagramSlabPool(sliceBytes: 1_200, maxSlices: 64, preAllocatedSlices: 4);
        Assert.Equal(pool.AllocatedCount, pool.FreeCount);

        Assert.True(pool.TryRent(out DatagramSlot? slot, out uint token));
        Assert.NotNull(slot);
        Assert.Equal(pool.AllocatedCount - 1, pool.FreeCount);

        var lease = new UdpFrameLease(slot, token, offset: 13, length: 5);
        "hello"u8.CopyTo(lease.Payload);
        Assert.Equal("hello"u8.ToArray(), lease.Payload.ToArray());

        lease.Dispose();
        lease.Dispose(); // Idempotent double-dispose must not double-return.
        Assert.Equal(pool.AllocatedCount, pool.FreeCount);
    }

    [Fact]
    public void Pool_Respects_MaxSlices_And_Recovers_After_Release()
    {
        var pool = new DatagramSlabPool(sliceBytes: 256, maxSlices: 8, preAllocatedSlices: 0);
        var held = new List<UdpFrameLease>(8);

        for (int i = 0; i < 8; i++)
        {
            Assert.True(pool.TryRent(out DatagramSlot? slot, out uint token));
            held.Add(new UdpFrameLease(slot!, token, 0, 256));
        }

        Assert.False(pool.TryRent(out _, out _));
        Assert.Equal(8, pool.AllocatedCount);
        Assert.Equal(0, pool.FreeCount);

        held[0].Dispose();
        Assert.True(pool.TryRent(out DatagramSlot? reused, out uint reusedToken));
        Assert.NotNull(reused);
        reused.Release(reusedToken);

        for (int i = 1; i < held.Count; i++)
        {
            held[i].Dispose();
        }

        Assert.Equal(8, pool.FreeCount);
    }

    [Fact]
    public void Pool_OomFailure_RollsBack_Cleanly_And_Recovers()
    {
        var pool = new DatagramSlabPool(sliceBytes: 1_200, maxSlices: 16_384, preAllocatedSlices: 1);
        int initialAllocated = pool.AllocatedCount;

        // Drain the first superblock.
        var leases = new List<UdpFrameLease>(initialAllocated);
        for (int i = 0; i < initialAllocated; i++)
        {
            Assert.True(pool.TryRent(out DatagramSlot? slot, out uint token));
            leases.Add(new UdpFrameLease(slot!, token, 0, 64));
        }

        pool.SetTestFailSuperBlockAlloc(() => true);
        Assert.False(pool.TryRent(out _, out _));
        Assert.Equal(initialAllocated, pool.AllocatedCount);
        Assert.Equal(0, pool.FreeCount);

        // Recovery succeeds when memory pressure lifts.
        pool.SetTestFailSuperBlockAlloc(null);
        Assert.True(pool.TryRent(out DatagramSlot? nextSlot, out uint nextToken));
        Assert.True(pool.AllocatedCount > initialAllocated);
        nextSlot!.Release(nextToken);

        foreach (UdpFrameLease lease in leases)
        {
            UdpFrameLease copy = lease;
            copy.Dispose();
        }

        Assert.Equal(pool.AllocatedCount, pool.FreeCount);
    }

    [Fact]
    public void Rent_And_Dispose_Allocates_Zero_Bytes_In_Steady_State()
    {
        var pool = new DatagramSlabPool(sliceBytes: 1_200, maxSlices: 64, preAllocatedSlices: 16);

        // Warm up helper past Tier-0/OSR promotion before measuring steady-state allocations.
        for (int round = 0; round < 64; round++)
        {
            RunRentDisposeBatch(pool, 100);
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        RunRentDisposeBatch(pool, 100_000);
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        Assert.Equal(0L, allocated);
        Assert.Equal(pool.AllocatedCount, pool.FreeCount);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void RunRentDisposeBatch(DatagramSlabPool pool, int iterations)
    {
        for (int i = 0; i < iterations; i++)
        {
            if (!pool.TryRent(out DatagramSlot? s, out uint t))
            {
                Assert.Fail("Unexpected pool exhaustion.");
            }

            var l = new UdpFrameLease(s!, t, 13, 32);
            l.Payload[0] = (byte)i;
            l.Dispose();
        }
    }

    [Fact]
    public async Task Concurrent_Rent_And_Release_Stress_Leaks_Zero_Slots()
    {
        var pool = new DatagramSlabPool(sliceBytes: 512, maxSlices: 256, preAllocatedSlices: 64);

        Task[] workers = Enumerable.Range(0, 8).Select(workerId => Task.Run(() =>
        {
            for (int i = 0; i < 25_000; i++)
            {
                if (pool.TryRent(out DatagramSlot? slot, out uint token))
                {
                    Span<byte> span = slot!.GetSpan(0, 8);
                    span[0] = (byte)workerId;
                    span[1] = (byte)i;
                    var lease = new UdpFrameLease(slot, token, 0, 8);
                    lease.Dispose();
                }
            }
        }, TestContext.Current.CancellationToken)).ToArray();

        await Task.WhenAll(workers);
        Assert.Equal(pool.AllocatedCount, pool.FreeCount);
    }
}
