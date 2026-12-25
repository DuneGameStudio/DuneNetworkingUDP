namespace DuneNetworkingUDP;

/// <summary>
/// Datagram delivery semantics supported by <see cref="UdpNetworkHost"/>.
/// </summary>
public enum UdpDeliveryMode : byte
{
    /// <summary>
    /// Out-of-order delivery permitted; exact duplicates and stale replays (&gt; 63 packets behind) are dropped.
    /// </summary>
    Unreliable = 0,

    /// <summary>
    /// Strictly forward-moving delivery; any datagram older than or equal to the newest received sequence is dropped.
    /// </summary>
    UnreliableSequenced = 1,
}
