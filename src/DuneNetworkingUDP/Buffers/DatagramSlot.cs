using System.Diagnostics;

namespace DuneNetworkingUDP.Buffers;

internal sealed class DatagramSlot
{
    private readonly byte[] _buffer;
    private readonly int _offset;
    private readonly int _capacity;
    private readonly DatagramSlabPool _pool;
    private uint _token;
    private int _released;

    internal DatagramSlot(byte[] buffer, int offset, int capacity, int sliceIndex, DatagramSlabPool pool)
    {
        _buffer = buffer;
        _offset = offset;
        _capacity = capacity;
        SliceIndex = sliceIndex;
        _pool = pool;
        _released = 1;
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
        Debug.Assert(Volatile.Read(ref _released) == 1, "Attempted to acquire a DatagramSlot that is still leased.");
        _token++;
        if (_token == 0)
        {
            _token = 1;
        }

        Volatile.Write(ref _released, 0);
        return _token;
    }

    internal void Release(uint expectedToken)
    {
        uint currentToken = Volatile.Read(ref _token);
        if (expectedToken == 0 || expectedToken != currentToken)
        {
            Debug.Fail("Stale or invalid DatagramSlot release token.");
            return;
        }

        if (Interlocked.CompareExchange(ref _released, 1, 0) != 0)
        {
            Debug.Fail("Double-release detected for DatagramSlot.");
            return;
        }

        _pool.Return(this);
    }

    internal void ReleaseDirect()
    {
        if (Interlocked.CompareExchange(ref _released, 1, 0) != 0)
        {
            Debug.Fail("Double-release detected for DatagramSlot.");
            return;
        }

        _pool.Return(this);
    }
}
