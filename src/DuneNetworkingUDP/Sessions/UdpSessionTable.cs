using System.Numerics;

namespace DuneNetworkingUDP.Sessions;

internal sealed class UdpSessionTable
{
    private readonly UdpSessionSlot[] _slots;
    private readonly FreeSlotStack _freeStack;

    private readonly Lock _mapLock = new();
    private readonly MapEntry[] _map;
    private readonly int _mapMask;

    private int _activeCount;

    internal UdpSessionTable(int maxConnections)
    {
        _slots = new UdpSessionSlot[maxConnections];
        for (int i = 0; i < maxConnections; i++)
        {
            _slots[i] = new UdpSessionSlot(i);
        }

        _freeStack = new FreeSlotStack(maxConnections);

        uint mapCapacity = BitOperations.RoundUpToPowerOf2((uint)Math.Max(16, (long)maxConnections * 2L));
        _map = new MapEntry[mapCapacity];
        _mapMask = (int)(mapCapacity - 1);
    }

    internal int Capacity => _slots.Length;

    internal int ActiveCount => Volatile.Read(ref _activeCount);

    internal int FreeSlotCount => _freeStack.FreeCount;

    internal UdpSessionSlot[] Slots => _slots;

    internal bool TryRentSlot(out UdpSessionSlot? slot)
    {
        if (!_freeStack.TryPop(out int index))
        {
            slot = null;
            return false;
        }

        Interlocked.Increment(ref _activeCount);
        slot = _slots[index];
        return true;
    }

    internal void ReturnUnusedSlot(int slotIndex)
    {
        _freeStack.Push(slotIndex);
        Interlocked.Decrement(ref _activeCount);
    }

    internal void RecycleSlot(int slotIndex)
    {
        _freeStack.Push(slotIndex);
        Interlocked.Decrement(ref _activeCount);
    }

    internal UdpSessionSlot? GetSlot(UdpConnectionHandle handle)
    {
        if (!handle.IsValid || (uint)handle.SlotIndex >= (uint)_slots.Length)
        {
            return null;
        }

        return _slots[handle.SlotIndex];
    }

    internal bool TryLookupBySessionId(ulong sessionId, out UdpSessionSlot? slot, out uint generation)
    {
        if (sessionId == 0)
        {
            slot = null;
            generation = 0;
            return false;
        }

        using (_mapLock.EnterScope())
        {
            int idx = HashSessionId(sessionId) & _mapMask;
            while (true)
            {
                ref readonly MapEntry entry = ref _map[idx];
                if (entry.SessionId == 0)
                {
                    slot = null;
                    generation = 0;
                    return false;
                }

                if (entry.SessionId == sessionId)
                {
                    slot = _slots[entry.SlotIndex];
                    generation = entry.Generation;
                    return true;
                }

                idx = (idx + 1) & _mapMask;
            }
        }
    }

    internal void InsertMapping(ulong sessionId, int slotIndex, uint generation)
    {
        using (_mapLock.EnterScope())
        {
            int idx = HashSessionId(sessionId) & _mapMask;
            while (_map[idx].SessionId != 0 && _map[idx].SessionId != sessionId)
            {
                idx = (idx + 1) & _mapMask;
            }

            _map[idx] = new MapEntry(sessionId, slotIndex, generation);
        }
    }

    internal void RemoveMapping(ulong sessionId, int slotIndex, uint generation)
    {
        if (sessionId == 0)
        {
            return;
        }

        using (_mapLock.EnterScope())
        {
            int idx = HashSessionId(sessionId) & _mapMask;
            while (true)
            {
                ref readonly MapEntry entry = ref _map[idx];
                if (entry.SessionId == 0)
                {
                    return;
                }

                if (entry.SessionId == sessionId && entry.SlotIndex == slotIndex && entry.Generation == generation)
                {
                    break;
                }

                idx = (idx + 1) & _mapMask;
            }

            // Backward-shift deletion preserves open-addressed linear probe chains with zero tombstones.
            int empty = idx;
            while (true)
            {
                idx = (idx + 1) & _mapMask;
                MapEntry current = _map[idx];
                if (current.SessionId == 0)
                {
                    _map[empty] = default;
                    return;
                }

                int home = HashSessionId(current.SessionId) & _mapMask;
                int distCurrent = (idx - home) & _mapMask;
                int distEmpty = (idx - empty) & _mapMask;
                if (distCurrent >= distEmpty)
                {
                    _map[empty] = current;
                    empty = idx;
                }
            }
        }
    }

    private static int HashSessionId(ulong sessionId)
    {
        ulong z = sessionId;
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EBUL;
        z ^= z >> 31;
        return (int)(z & 0x7FFF_FFFFUL);
    }

    private readonly struct MapEntry(ulong sessionId, int slotIndex, uint generation)
    {
        public readonly ulong SessionId = sessionId;
        public readonly int SlotIndex = slotIndex;
        public readonly uint Generation = generation;
    }
}
