using System.Net;
using DuneNetworkingUDP.Sessions;

namespace DuneNetworkingUDP;

/// <summary>
/// Zero-allocation context passed synchronously to <see cref="IUdpTransportCallbacks"/>.
/// Provides O(1) generation-checked access to the backing session slot's user tag.
/// </summary>
public readonly struct UdpConnectionContext
{
    private readonly UdpSessionSlot? _slot;

    internal UdpConnectionContext(UdpSessionSlot slot, UdpConnectionHandle handle, EndPoint? remoteEndPoint)
    {
        _slot = slot;
        Handle = handle;
        RemoteEndPoint = remoteEndPoint;
    }

    /// <summary>Gets the ABA-safe handle identifying this UDP session.</summary>
    public UdpConnectionHandle Handle { get; }

    /// <summary>Gets the cached remote network endpoint of the session, if available.</summary>
    public EndPoint? RemoteEndPoint { get; }

    /// <summary>
    /// Gets or sets the user tag stored directly on the session slot.
    /// Remains valid throughout <see cref="IUdpTransportCallbacks.OnConnected"/>,
    /// <see cref="IUdpTransportCallbacks.OnFrame"/>, and <see cref="IUdpTransportCallbacks.OnDisconnected"/>.
    /// </summary>
    public object? Tag
    {
        get => _slot?.GetTag(Handle.Generation);
        set => _slot?.SetTag(Handle.Generation, value);
    }
}
