using DuneNetworkingUDP.Sessions;

namespace DuneNetworkingUDP.Tests.Sessions;

public sealed class UdpSessionTableTests
{
    [Fact]
    public void SessionTable_Fuzz_200k_Cycles_Matches_Reference_And_Leaks_Nothing()
    {
        const int capacity = 256;
        var table = new UdpSessionTable(capacity);
        var reference = new Dictionary<ulong, (int SlotIndex, uint Gen)>();
        var activeIds = new List<ulong>();
        var rng = new Random(2026);
        ulong nextId = 1;
        uint nextGen = 1;

        for (int i = 0; i < 200_000; i++)
        {
            bool doInsert = reference.Count == 0 || (reference.Count < capacity && rng.Next(2) == 0);
            if (doInsert)
            {
                Assert.True(table.TryRentSlot(out UdpSessionSlot? slot));
                ulong id = nextId++;
                uint gen = nextGen++;
                if (gen == 0)
                {
                    gen = nextGen++;
                }

                table.InsertMapping(id, slot!.SlotIndex, gen);
                reference.Add(id, (slot.SlotIndex, gen));
                activeIds.Add(id);
            }
            else
            {
                int pick = rng.Next(activeIds.Count);
                ulong id = activeIds[pick];
                activeIds[pick] = activeIds[^1];
                activeIds.RemoveAt(activeIds.Count - 1);

                (int expectedSlot, uint expectedGen) = reference[id];
                Assert.True(table.TryLookupBySessionId(id, out UdpSessionSlot? found, out uint foundGen));
                Assert.Equal(expectedSlot, found!.SlotIndex);
                Assert.Equal(expectedGen, foundGen);

                table.RemoveMapping(id, expectedSlot, expectedGen);
                table.RecycleSlot(expectedSlot);
                reference.Remove(id);

                Assert.False(table.TryLookupBySessionId(id, out _, out _));
            }
        }

        foreach ((ulong id, (int slotIndex, uint gen)) in reference)
        {
            Assert.True(table.TryLookupBySessionId(id, out UdpSessionSlot? found, out uint foundGen));
            Assert.Equal(slotIndex, found!.SlotIndex);
            Assert.Equal(gen, foundGen);
            table.RemoveMapping(id, slotIndex, gen);
            table.RecycleSlot(slotIndex);
        }

        Assert.Equal(0, table.ActiveCount);
        Assert.Equal(capacity, table.FreeSlotCount);
    }

    [Fact]
    public void SessionTable_Lookup_Allocates_Zero_Bytes()
    {
        var table = new UdpSessionTable(128);
        Assert.True(table.TryRentSlot(out UdpSessionSlot? slot));
        table.InsertMapping(0x1234_5678_9ABC_DEF0UL, slot!.SlotIndex, 1);

        for (int i = 0; i < 1_000; i++)
        {
            Assert.True(table.TryLookupBySessionId(0x1234_5678_9ABC_DEF0UL, out _, out _));
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 100_000; i++)
        {
            if (!table.TryLookupBySessionId(0x1234_5678_9ABC_DEF0UL, out _, out _))
            {
                Assert.Fail("Session missing.");
            }
        }

        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        Assert.Equal(0L, allocated);
    }
}
