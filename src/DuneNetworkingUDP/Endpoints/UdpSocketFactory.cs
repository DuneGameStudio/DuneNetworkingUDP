using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;

namespace DuneNetworkingUDP.Endpoints;

internal static class UdpSocketFactory
{
    private const int SioUdpConnReset = -1744830452; // 0x9800000C
    private const int LinuxSolSocket = 1;
    private const int LinuxSoReusePort = 15;

    private static readonly IPEndPoint IPv4Template = new(IPAddress.Any, 0);
    private static readonly IPEndPoint IPv6Template = new(IPAddress.IPv6Any, 0);

    internal static Socket CreateConfiguredSocket(
        AddressFamily addressFamily,
        ResolvedUdpOptions options,
        bool dualMode,
        bool enableLinuxReusePort)
    {
        var socket = new Socket(addressFamily, SocketType.Dgram, ProtocolType.Udp);

        if (addressFamily == AddressFamily.InterNetworkV6 && dualMode)
        {
            socket.DualMode = true;
        }

        if (enableLinuxReusePort && IsLinuxReusePortSupported())
        {
            int enableOpt = 1;
            socket.SetRawSocketOption(
                LinuxSolSocket,
                LinuxSoReusePort,
                MemoryMarshal.AsBytes(MemoryMarshal.CreateReadOnlySpan(ref enableOpt, 1)));
        }

        if (OperatingSystem.IsWindows())
        {
            socket.IOControl((IOControlCode)SioUdpConnReset, [0, 0, 0, 0], null);
        }

        socket.ReceiveBufferSize = options.SocketReceiveBufferBytes;
        socket.SendBufferSize = options.SocketSendBufferBytes;

        if (options.DontFragment && addressFamily == AddressFamily.InterNetwork)
        {
            socket.DontFragment = true;
        }

        socket.Blocking = false;
        return socket;
    }

    internal static SocketAddress CreateReceiveAddressBuffer(Socket socket)
    {
        return new SocketAddress(socket.AddressFamily);
    }

    internal static IPEndPoint NormalizeEndPoint(SocketAddress socketAddress)
    {
        IPEndPoint template = socketAddress.Family == AddressFamily.InterNetworkV6
            ? IPv6Template
            : IPv4Template;

        var ep = (IPEndPoint)template.Create(socketAddress);
        if (ep.Address.IsIPv4MappedToIPv6)
        {
            return new IPEndPoint(ep.Address.MapToIPv4(), ep.Port);
        }

        return ep;
    }

    internal static IPEndPoint NormalizeEndPoint(IPEndPoint endPoint)
    {
        if (endPoint.Address.IsIPv4MappedToIPv6)
        {
            return new IPEndPoint(endPoint.Address.MapToIPv4(), endPoint.Port);
        }

        return endPoint;
    }

    internal static bool IsLinuxReusePortSupported() =>
        OperatingSystem.IsLinux() &&
        RuntimeInformation.ProcessArchitecture is
            Architecture.X64 or
            Architecture.Arm64 or
            Architecture.X86 or
            Architecture.Arm or
            Architecture.Ppc64le or
            Architecture.S390x or
            Architecture.RiscV64;

    internal static bool IsTransientReceiveError(SocketError error) =>
        error is
            SocketError.ConnectionReset or
            SocketError.MessageSize or
            SocketError.Interrupted or
            SocketError.WouldBlock or
            SocketError.TryAgain or
            SocketError.NetworkReset or
            SocketError.HostUnreachable or
            SocketError.NetworkUnreachable or
            SocketError.ConnectionRefused or
            SocketError.TimedOut;

    internal static UdpSendStatus TrySendDatagram(
        Socket socket,
        ReadOnlySpan<byte> datagram,
        SocketAddress remoteAddress)
    {
        // Cold-path BCL boundary: Socket.SendTo has no Try* variant for WouldBlock/disposed sockets.
        try
        {
            int sent = socket.SendTo(datagram, SocketFlags.None, remoteAddress);
            return sent == datagram.Length ? UdpSendStatus.Sent : UdpSendStatus.BufferFull;
        }
        catch (SocketException ex)
        {
            return ex.SocketErrorCode switch
            {
                SocketError.WouldBlock or SocketError.TryAgain or SocketError.NoBufferSpaceAvailable => UdpSendStatus.BufferFull,
                SocketError.MessageSize => UdpSendStatus.TooLarge,
                _ => UdpSendStatus.Closed,
            };
        }
        catch (ObjectDisposedException)
        {
            return UdpSendStatus.Closed;
        }
    }
}
