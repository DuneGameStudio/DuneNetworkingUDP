namespace DuneNetworkingUDP;

/// <summary>Configuration options for <see cref="UdpServerListener"/>.</summary>
public sealed class UdpListenerOptions
{
    /// <summary>
    /// Gets or sets the number of <c>SO_REUSEPORT</c> sockets bound to the same port on Linux
    /// (one persistent receive loop per socket for multi-core receive scaling).
    /// Automatically clamps to <c>1</c> on Windows and macOS.
    /// </summary>
    public int ReusePortSockets { get; init; } = 1;

    /// <summary>
    /// Gets or sets a value indicating whether an <see cref="System.Net.IPAddress.IPv6Any"/> listener enables dual-mode IPv4+IPv6 reception.
    /// Defaults to <see langword="true"/>.
    /// </summary>
    public bool DualMode { get; init; } = true;
}
