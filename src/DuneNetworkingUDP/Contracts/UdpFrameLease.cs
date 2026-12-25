using DuneNetworkingUDP.Buffers;

namespace DuneNetworkingUDP;

/// <summary>
/// Zero-allocation, generation-guarded view of a received UDP payload inside a pinned POH datagram slot.
/// Safe to mutate in-place and safe to transfer across threads.
/// Callers must invoke <see cref="Dispose"/> exactly once when finished.
/// </summary>
public struct UdpFrameLease : IDisposable
{
    private DatagramSlot? _slot;
    private readonly uint _token;
    private readonly int _offset;
    private readonly int _length;

    internal UdpFrameLease(DatagramSlot slot, uint token, int offset, int length)
    {
        _slot = slot;
        _token = token;
        _offset = offset;
        _length = length;
    }

    /// <summary>Gets the payload length in bytes.</summary>
    public readonly int Length => _length;

    /// <summary>Gets a value indicating whether this lease holds no payload bytes.</summary>
    public readonly bool IsEmpty => _slot is null || _length == 0;

    /// <summary>Gets a mutable span over the leased payload bytes inside the pinned datagram slot.</summary>
    public readonly Span<byte> Payload => _slot is not null ? _slot.GetSpan(_offset, _length) : Span<byte>.Empty;

    /// <summary>Idempotently releases the lease, returning the backing datagram slot to its pool.</summary>
    public void Dispose()
    {
        DatagramSlot? slot = _slot;
        _slot = null;
        slot?.Release(_token);
    }
}
