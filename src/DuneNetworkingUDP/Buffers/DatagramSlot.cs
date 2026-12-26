using System.Diagnostics;

namespace DuneNetworkingUDP.Buffers;

internal sealed class DatagramSlot
{
    private readonly byte[] _buffer;
    private readonly int _offset;
    private readonly int _capacity;
    private readonly DatagramSlabPool _pool;
    private long _leaseState; // [32b Token | 31b unused | 1b ReleasedBit]

    internal DatagramSlot(byte[] buffer, int offset, int capacity, int sliceIndex, DatagramSlabPool pool)
    {
        _buffer = buffer;
        _offset = offset;
        _capacity = capacity;
        SliceIndex = sliceIndex;
        _pool = pool;
        _leaseState = 1L;
    }

    internal int SliceIndex { get; }

    internal int Capacity => _capacity;

    internal Memory<byte> Memory => _buffer.AsMemory(_offset, _capacity);

    internal Span<byte> GetSpan(int offset, int length)
    {
        Debug.Assert(offset >= 0 && length >= 0 && offset + length <= _capacity, "Requested span exceeds DatagramSlot bounds.");
        return _buffer.AsSpan(_offset + offset, length);
    }

    internal uint Acquire()
    {
        while (true)
        {
            long current = Volatile.Read(ref _leaseState);
            if ((current & 1L) == 0L)
            {
                Debug.Assert(false, "Attempted to acquire a DatagramSlot that is still leased.");
                return 0;
            }

            uint nextToken = unchecked((uint)(current >> 32) + 1U);
            if (nextToken == 0U)
            {
                nextToken = 1U;
            }

            long nextState = (long)nextToken << 32; // ReleasedBit = 0
            if (Interlocked.CompareExchange(ref _leaseState, nextState, current) == current)
            {
                return nextToken;
            }
        }
    }

    internal bool TryRelease(uint expectedToken)
    {
        if (expectedToken == 0)
        {
            return false;
        }

        long expectedState = (long)expectedToken << 32; // ReleasedBit = 0
        long releasedState = expectedState | 1L;
        if (Interlocked.CompareExchange(ref _leaseState, releasedState, expectedState) != expectedState)
        {
            return false;
        }

        _pool.Return(this);
        return true;
    }

    internal void Release(uint expectedToken)
    {
        if (!TryRelease(expectedToken))
        {
            Debug.Fail("Stale, invalid, or double DatagramSlot release detected.");
        }
    }

    internal void ReleaseDirect()
    {
        while (true)
        {
            long current = Volatile.Read(ref _leaseState);
            if ((current & 1L) != 0L)
            {
                Debug.Fail("Double-release detected for DatagramSlot.");
                return;
            }

            long releasedState = current | 1L;
            if (Interlocked.CompareExchange(ref _leaseState, releasedState, current) == current)
            {
                _pool.Return(this);
                return;
            }
        }
    }
}
