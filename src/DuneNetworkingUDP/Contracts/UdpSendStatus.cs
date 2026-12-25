namespace DuneNetworkingUDP;

/// <summary>Result of attempting to serialize and send an outbound UDP datagram.</summary>
public enum UdpSendStatus : byte
{
    /// <summary>Datagram was serialized and handed to the OS UDP socket.</summary>
    Sent = 0,

    /// <summary>Handle is invalid/stale, or the session or socket is closed.</summary>
    Closed = 1,

    /// <summary>OS send buffer or jumbo datagram pool was temporarily full.</summary>
    BufferFull = 2,

    /// <summary>Requested maximum payload length was less than or equal to zero.</summary>
    InvalidLength = 3,

    /// <summary>Requested maximum payload length exceeded the session's negotiated maximum payload size.</summary>
    TooLarge = 4,

    /// <summary><see cref="IUdpFrameWriter.Write"/> returned a value outside [1 .. maxPayloadLength]; send aborted.</summary>
    InvalidWriterLength = 5,
}
