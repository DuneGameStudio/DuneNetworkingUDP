namespace DuneNetworkingUDP;

/// <summary>
/// Synchronous, zero-allocation UDP transport event sink.
/// Guarantees strictly sequential, non-overlapping delivery per session:
/// <see cref="OnConnected"/> followed by zero or more <see cref="OnFrame"/> calls, then <see cref="OnDisconnected"/>.
/// Implementations must not throw.
/// </summary>
public interface IUdpTransportCallbacks
{
    /// <summary>
    /// Invoked synchronously when a session is activated.
    /// </summary>
    /// <param name="ctx">Session context for the newly connected peer.</param>
    void OnConnected(UdpConnectionContext ctx);

    /// <summary>
    /// Optionally authenticates and/or decrypts an inbound payload in place before the transport commits
    /// replay-window state, address migration, or idle-timeout refreshes.
    /// Returns <see langword="true"/> by default, treating the full payload as authenticated.
    /// </summary>
    /// <param name="ctx">Session context for the receiving peer (carries the current endpoint prior to migration).</param>
    /// <param name="payload">Mutable inbound payload slice inside the pinned datagram slot.</param>
    /// <param name="mode">Delivery mode indicated by the incoming datagram header.</param>
    /// <param name="authenticatedLength">Number of authenticated payload bytes to expose in <see cref="OnFrame"/>.</param>
    /// <returns><see langword="true"/> to commit transport state and invoke <see cref="OnFrame"/>; <see langword="false"/> to drop without mutating session state.</returns>
    bool TryAuthenticateFrame(UdpConnectionContext ctx, Span<byte> payload, UdpDeliveryMode mode, out int authenticatedLength)
    {
        authenticatedLength = payload.Length;
        return true;
    }

    /// <summary>
    /// Invoked synchronously for each accepted inbound data datagram.
    /// Ownership of <paramref name="lease"/> transfers to the callee, which must dispose it once finished.
    /// </summary>
    /// <param name="ctx">Session context for the receiving peer.</param>
    /// <param name="lease">Mutable payload lease backed by a pinned POH datagram slot.</param>
    /// <param name="mode">Delivery mode indicated by the incoming datagram header.</param>
    void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode);

    /// <summary>
    /// Invoked exactly once per activated session after active callbacks complete.
    /// <see cref="UdpConnectionContext.Tag"/> remains readable throughout this callback.
    /// </summary>
    /// <param name="ctx">Session context for the disconnected peer.</param>
    /// <param name="reason">Terminal reason for the disconnect.</param>
    void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason);
}
