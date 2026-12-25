using System.Net.Sockets;

namespace DuneNetworkingUDP;

/// <summary>Outcome of an asynchronous outbound UDP handshake attempt.</summary>
/// <param name="Handle">Activated session handle on success; <see cref="UdpConnectionHandle.Invalid"/> on failure.</param>
/// <param name="SocketError">Socket error code reported by the OS or dialer.</param>
/// <param name="TimedOut"><see langword="true"/> if the handshake expired before receiving Accept.</param>
/// <param name="CapacityExceeded"><see langword="true"/> if local host session capacity was full when activating.</param>
public readonly record struct UdpConnectResult(
    UdpConnectionHandle Handle,
    SocketError SocketError,
    bool TimedOut = false,
    bool CapacityExceeded = false)
{
    /// <summary>Gets a value indicating whether the session was established and activated.</summary>
    public bool IsSuccess => Handle.IsValid;
}
