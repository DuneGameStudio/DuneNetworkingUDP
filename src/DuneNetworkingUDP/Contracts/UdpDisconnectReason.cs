namespace DuneNetworkingUDP;

/// <summary>Reason why a UDP session transitioned to disconnected.</summary>
public enum UdpDisconnectReason : byte
{
    /// <summary>No disconnect reason has been recorded.</summary>
    None = 0,

    /// <summary>Remote peer sent a disconnect control datagram.</summary>
    RemoteClosed = 1,

    /// <summary>Application invoked Disconnect.</summary>
    LocalDisconnect = 2,

    /// <summary>OS socket reported an unrecoverable transport error.</summary>
    TransportError = 3,

    /// <summary>Protocol validation failed for this session.</summary>
    ProtocolError = 4,

    /// <summary>Inbound idle deadline expired without receiving a valid datagram.</summary>
    IdleTimeout = 5,

    /// <summary>Host shutdown aborted remaining active sessions.</summary>
    HostShutdown = 6,
}
