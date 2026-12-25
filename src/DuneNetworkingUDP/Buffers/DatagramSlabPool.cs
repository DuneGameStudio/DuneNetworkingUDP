using System.Diagnostics;

namespace DuneNetworkingUDP.Buffers;

internal sealed class DatagramSlabPool
{
    internal const int TargetSuperBlockBytes = 8 * 1024 * 1024;

    private readonly Lock _lock = new();
    private DatagramSlot[] _freeStack;
#if DEBUG
    private bool[] _inPool;
#endif
    private int _freeTop;
    private int _allocatedCount;
    private Func<bool>? _testShouldFailSuperBlockAlloc;

    internal DatagramSlabPool(int sliceBytes, int maxSlices, int preAllocatedSlices = 0)
    {
        if (sliceBytes < 1 || sliceBytes > UdpNetworkHostOptions.MaxSupportedDatagramBytes)
        {
            throw new ArgumentOutOfRangeException(
                nameof(sliceBytes),
                sliceBytes,
                $"sliceBytes must be between 1 and {UdpNetworkHostOptions.MaxSupportedDatagramBytes}.");
        }

        if (maxSlices < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(maxSlices), maxSlices, "maxSlices must be at least 1.");
        }

        if (preAllocatedSlices < 0 || preAllocatedSlices > maxSlices)
        {
            throw new ArgumentOutOfRangeException(
                nameof(preAllocatedSlices),
                preAllocatedSlices,
                $"preAllocatedSlices must be between 0 and {maxSlices}.");
        }

        SliceBytes = sliceBytes;
        MaxSlices = maxSlices;
        SlicesPerBlock = Math.Min(maxSlices, Math.Max(1, TargetSuperBlockBytes / sliceBytes));

        int initialCapacity = Math.Min(maxSlices, Math.Max(SlicesPerBlock, preAllocatedSlices));
        _freeStack = new DatagramSlot[initialCapacity];
#if DEBUG
        _inPool = new bool[initialCapacity];
#endif

        while (_allocatedCount < preAllocatedSlices)
        {
            if (!TryAllocateNextSuperBlockLocked())
            {
                throw new InvalidOperationException("Failed to pre-allocate UDP datagram slab superblock due to insufficient memory.");
            }
        }
    }

    internal int SliceBytes { get; }

    internal int MaxSlices { get; }

    internal int SlicesPerBlock { get; }

    internal int AllocatedCount
    {
        get
        {
            using (_lock.EnterScope())
            {
                return _allocatedCount;
            }
        }
    }

    internal int FreeCount
    {
        get
        {
            using (_lock.EnterScope())
            {
                return _freeTop;
            }
        }
    }

    internal void SetTestFailSuperBlockAlloc(Func<bool>? predicate)
    {
        using (_lock.EnterScope())
        {
            _testShouldFailSuperBlockAlloc = predicate;
        }
    }

    internal bool TryRent(out DatagramSlot? slot, out uint token)
    {
        using (_lock.EnterScope())
        {
            if (_freeTop == 0)
            {
                if (_allocatedCount >= MaxSlices || !TryAllocateNextSuperBlockLocked())
                {
                    slot = null;
                    token = 0;
                    return false;
                }
            }

            slot = _freeStack[--_freeTop];
            _freeStack[_freeTop] = null!;
#if DEBUG
            Debug.Assert(_inPool[slot.SliceIndex], "Rented DatagramSlot was not marked in-pool.");
            _inPool[slot.SliceIndex] = false;
#endif
        }

        token = slot.Acquire();
        return true;
    }

    internal void Return(DatagramSlot slot)
    {
        using (_lock.EnterScope())
        {
#if DEBUG
            Debug.Assert((uint)slot.SliceIndex < (uint)_allocatedCount, "Returned DatagramSlot has invalid SliceIndex.");
            Debug.Assert(!_inPool[slot.SliceIndex], "Double-return detected for DatagramSlot.");
            _inPool[slot.SliceIndex] = true;
#endif
            _freeStack[_freeTop++] = slot;
        }
    }

    private bool TryAllocateNextSuperBlockLocked()
    {
        if (_testShouldFailSuperBlockAlloc?.Invoke() == true)
        {
            return false;
        }

        int remaining = MaxSlices - _allocatedCount;
        int count = Math.Min(SlicesPerBlock, remaining);
        int neededCapacity = _allocatedCount + count;
        int savedFreeTop = _freeTop;
        int savedAllocatedCount = _allocatedCount;

        // Cold-path BCL boundary: GC.AllocateUninitializedArray has no Try* variant.
        try
        {
            if (neededCapacity > _freeStack.Length)
            {
                int newCapacity = (int)Math.Min(MaxSlices, Math.Max((long)neededCapacity, (long)_freeStack.Length * 2));
                Array.Resize(ref _freeStack, newCapacity);
#if DEBUG
                Array.Resize(ref _inPool, newCapacity);
#endif
            }

            byte[] superBlock = GC.AllocateUninitializedArray<byte>(count * SliceBytes, pinned: true);
            var slots = new DatagramSlot[count];
            int baseSliceIndex = savedAllocatedCount;

            for (int i = 0; i < count; i++)
            {
                slots[i] = new DatagramSlot(superBlock, i * SliceBytes, SliceBytes, baseSliceIndex + i, this);
            }

            _allocatedCount = baseSliceIndex + count;
            for (int i = count - 1; i >= 0; i--)
            {
                _freeStack[_freeTop++] = slots[i];
#if DEBUG
                _inPool[slots[i].SliceIndex] = true;
#endif
            }

            return true;
        }
        catch (OutOfMemoryException)
        {
            _freeTop = savedFreeTop;
            _allocatedCount = savedAllocatedCount;
            return false;
        }
    }
}
