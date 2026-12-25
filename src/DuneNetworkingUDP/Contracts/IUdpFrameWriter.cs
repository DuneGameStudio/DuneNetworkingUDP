namespace DuneNetworkingUDP;

/// <summary>
/// Zero-copy outbound UDP payload serializer compatible with stack-only <see langword="ref struct"/> implementations.
/// Must perform fast, pure in-memory serialization only (no blocking I/O).
/// </summary>
public interface IUdpFrameWriter
{
    /// <summary>
    /// Writes payload bytes directly into the outbound datagram slice.
    /// </summary>
    /// <param name="destination">Contiguous buffer slice of length equal to the requested maximum payload length.</param>
    /// <returns>Actual payload bytes written in [1 .. destination.Length], or a value &lt;= 0 to abort without sending.</returns>
    int Write(scoped Span<byte> destination);
}
