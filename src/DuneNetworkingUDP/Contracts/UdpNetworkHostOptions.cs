using DuneNetworkingUDP.Protocol;

namespace DuneNetworkingUDP;

/// <summary>
/// Configuration options for <see cref="UdpNetworkHost"/>.
/// Nullable derived options resolve automatically against sibling values during validation.
/// </summary>
public sealed class UdpNetworkHostOptions
{
    /// <summary>Minimum allowed datagram size in bytes (covers anti-amplification Hello size).</summary>
    public const int MinDatagramBytes = 128;

    /// <summary>Default MTU-safe datagram size in bytes (avoids IP fragmentation across Ethernet/PPPoE/IPv6/VPN).</summary>
    public const int DefaultDatagramBytes = 1_200;

    /// <summary>Maximum allowed IPv4 UDP datagram payload size in bytes.</summary>
    public const int MaxSupportedDatagramBytes = 65_507;

    /// <summary>Gets or sets the maximum number of simultaneous active UDP sessions.</summary>
    public int MaxConnections { get; init; } = 4_096;

    /// <summary>Gets or sets the maximum wire datagram size in bytes (including the 13-byte transport header).</summary>
    public int MaxDatagramBytes { get; init; } = DefaultDatagramBytes;

    /// <summary>
    /// Gets or sets the maximum number of pooled pinned datagram slots for in-flight receives and jumbo sends.
    /// Defaults to <c>max(32, MaxConnections * 4)</c>.
    /// </summary>
    public int? MaxDatagramSlots { get; init; }

    /// <summary>
    /// Gets or sets the number of pinned datagram slots pre-warmed at host construction.
    /// Defaults to <c>min(256, MaxDatagramSlots)</c>.
    /// </summary>
    public int? PreAllocatedDatagramSlots { get; init; }

    /// <summary>
    /// Gets or sets a value indicating whether servers require the stateless HMAC-SHA256 anti-amplification cookie handshake.
    /// Set to <see langword="false"/> for trusted 1-RTT LAN setups.
    /// </summary>
    public bool RequireHandshakeCookie { get; init; } = true;

    /// <summary>Gets or sets the cookie time-bucket rotation interval (minimum 5 seconds).</summary>
    public TimeSpan CookieRotationInterval { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets or sets a value indicating whether active server sessions seamlessly migrate to a new source IP/port
    /// when receiving valid data packets carrying their active SessionId. Client sessions remain pinned to their dialed endpoint.
    /// </summary>
    public bool AllowAddressMigration { get; init; } = true;

    /// <summary>
    /// Gets or sets a value indicating whether unauthenticated Heartbeat packets (13 B) may trigger peer address migration
    /// on server sessions. Defaults to <see langword="false"/>.
    /// </summary>
    public bool AllowHeartbeatMigration { get; init; }

    /// <summary>
    /// Gets or sets an optional callback invoked when an inbound data datagram is dropped due to datagram slab pool exhaustion.
    /// Keep implementations fast and non-blocking.
    /// </summary>
    public Action? OnDatagramPoolExhausted { get; init; }

    /// <summary>Gets or sets the retry interval for client Hello / HelloWithCookie datagrams (minimum 20 ms).</summary>
    public TimeSpan HandshakeRetryInterval { get; init; } = TimeSpan.FromMilliseconds(250);

    /// <summary>Gets or sets the shared timeout reaper interval. Set to <see cref="TimeSpan.Zero"/> to disable reaping and heartbeats.</summary>
    public TimeSpan ReaperInterval { get; init; } = TimeSpan.FromMilliseconds(500);

    /// <summary>Gets or sets the inbound idle timeout. Set to <see cref="TimeSpan.Zero"/> to disable.</summary>
    public TimeSpan IdleTimeout { get; init; } = TimeSpan.FromSeconds(15);

    /// <summary>Gets or sets the automatic keepalive heartbeat ping interval. Set to <see cref="TimeSpan.Zero"/> to disable.</summary>
    public TimeSpan HeartbeatInterval { get; init; } = TimeSpan.FromSeconds(3);

    /// <summary>Gets or sets the OS <c>SO_RCVBUF</c> size in bytes for UDP sockets.</summary>
    public int SocketReceiveBufferBytes { get; init; } = 1_048_576;

    /// <summary>Gets or sets the OS <c>SO_SNDBUF</c> size in bytes for UDP sockets.</summary>
    public int SocketSendBufferBytes { get; init; } = 1_048_576;

    /// <summary>Gets or sets a value indicating whether the IP Don't Fragment flag is enabled on IPv4 sockets.</summary>
    public bool DontFragment { get; init; }

    /// <summary>Gets the maximum user payload bytes per datagram after subtracting the 13-byte transport header.</summary>
    public int MaxPayloadBytes => MaxDatagramBytes - UdpHeaderCodec.HeaderSize;

    internal ResolvedUdpOptions ResolveAndValidate()
    {
        if (!Environment.Is64BitProcess)
        {
            throw new PlatformNotSupportedException("DuneNetworkingUDP requires a 64-bit process.");
        }

        if (MaxConnections < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxConnections), MaxConnections, "MaxConnections must be at least 1.");
        }

        if (MaxDatagramBytes is < MinDatagramBytes or > MaxSupportedDatagramBytes)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxDatagramBytes),
                MaxDatagramBytes,
                $"MaxDatagramBytes must be between {MinDatagramBytes} and {MaxSupportedDatagramBytes}.");
        }

        long defaultMaxSlots = Math.Max(32L, Math.Min((long)int.MaxValue, (long)MaxConnections * 4L));
        int resolvedMaxSlots = MaxDatagramSlots ?? (int)defaultMaxSlots;
        if (resolvedMaxSlots < 16)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxDatagramSlots), resolvedMaxSlots, "MaxDatagramSlots must be at least 16.");
        }

        int resolvedPreAllocatedSlots = PreAllocatedDatagramSlots ?? Math.Min(256, resolvedMaxSlots);
        if (resolvedPreAllocatedSlots < 0 || resolvedPreAllocatedSlots > resolvedMaxSlots)
        {
            throw new ArgumentOutOfRangeException(
                nameof(PreAllocatedDatagramSlots),
                resolvedPreAllocatedSlots,
                $"PreAllocatedDatagramSlots must be between 0 and {resolvedMaxSlots}.");
        }

        if (CookieRotationInterval < TimeSpan.FromSeconds(5))
        {
            throw new ArgumentOutOfRangeException(nameof(CookieRotationInterval), CookieRotationInterval, "CookieRotationInterval must be at least 5 seconds.");
        }

        if (HandshakeRetryInterval < TimeSpan.FromMilliseconds(20))
        {
            throw new ArgumentOutOfRangeException(nameof(HandshakeRetryInterval), HandshakeRetryInterval, "HandshakeRetryInterval must be at least 20 ms.");
        }

        if (ReaperInterval < TimeSpan.Zero || ReaperInterval.TotalMilliseconds > uint.MaxValue - 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(ReaperInterval),
                ReaperInterval,
                $"ReaperInterval must be between TimeSpan.Zero and {uint.MaxValue - 1} ms.");
        }

        if (IdleTimeout < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(IdleTimeout), IdleTimeout, "IdleTimeout cannot be negative.");
        }

        if (HeartbeatInterval < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(HeartbeatInterval), HeartbeatInterval, "HeartbeatInterval cannot be negative.");
        }

        if (SocketReceiveBufferBytes < 4_096)
        {
            throw new ArgumentOutOfRangeException(nameof(SocketReceiveBufferBytes), SocketReceiveBufferBytes, "SocketReceiveBufferBytes must be at least 4096.");
        }

        if (SocketSendBufferBytes < 4_096)
        {
            throw new ArgumentOutOfRangeException(nameof(SocketSendBufferBytes), SocketSendBufferBytes, "SocketSendBufferBytes must be at least 4096.");
        }

        return new ResolvedUdpOptions(
            MaxConnections: MaxConnections,
            MaxDatagramBytes: MaxDatagramBytes,
            MaxPayloadBytes: MaxDatagramBytes - UdpHeaderCodec.HeaderSize,
            MaxDatagramSlots: resolvedMaxSlots,
            PreAllocatedDatagramSlots: resolvedPreAllocatedSlots,
            RequireHandshakeCookie: RequireHandshakeCookie,
            CookieRotationMs: (long)CookieRotationInterval.TotalMilliseconds,
            AllowAddressMigration: AllowAddressMigration,
            AllowHeartbeatMigration: AllowHeartbeatMigration,
            OnDatagramPoolExhausted: OnDatagramPoolExhausted,
            HandshakeRetryInterval: HandshakeRetryInterval,
            ReaperInterval: ReaperInterval,
            IdleTimeoutMs: IdleTimeout == TimeSpan.Zero ? 0L : Math.Max(1L, (long)IdleTimeout.TotalMilliseconds),
            HeartbeatIntervalMs: HeartbeatInterval == TimeSpan.Zero ? 0L : Math.Max(1L, (long)HeartbeatInterval.TotalMilliseconds),
            SocketReceiveBufferBytes: SocketReceiveBufferBytes,
            SocketSendBufferBytes: SocketSendBufferBytes,
            DontFragment: DontFragment);
    }
}

internal readonly record struct ResolvedUdpOptions(
    int MaxConnections,
    int MaxDatagramBytes,
    int MaxPayloadBytes,
    int MaxDatagramSlots,
    int PreAllocatedDatagramSlots,
    bool RequireHandshakeCookie,
    long CookieRotationMs,
    bool AllowAddressMigration,
    bool AllowHeartbeatMigration,
    Action? OnDatagramPoolExhausted,
    TimeSpan HandshakeRetryInterval,
    TimeSpan ReaperInterval,
    long IdleTimeoutMs,
    long HeartbeatIntervalMs,
    int SocketReceiveBufferBytes,
    int SocketSendBufferBytes,
    bool DontFragment);
