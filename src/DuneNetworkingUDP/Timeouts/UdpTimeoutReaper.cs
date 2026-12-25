using System.Net;
using System.Net.Sockets;
using DuneNetworkingUDP.Endpoints;
using DuneNetworkingUDP.Protocol;
using DuneNetworkingUDP.Sessions;

namespace DuneNetworkingUDP.Timeouts;

internal sealed class UdpTimeoutReaper : IAsyncDisposable
{
    private readonly UdpSessionTable _sessions;
    private readonly long _idleTimeoutMs;
    private readonly long _heartbeatIntervalMs;
    private readonly Action<UdpConnectionHandle, UdpDisconnectReason> _disconnectCallback;
    private readonly Timer? _timer;
    private int _scanning;
    private int _disposed;

    internal UdpTimeoutReaper(
        ResolvedUdpOptions options,
        UdpSessionTable sessions,
        Action<UdpConnectionHandle, UdpDisconnectReason> disconnectCallback)
    {
        _sessions = sessions;
        _idleTimeoutMs = options.IdleTimeoutMs;
        _heartbeatIntervalMs = options.HeartbeatIntervalMs;
        _disconnectCallback = disconnectCallback;

        if (options.ReaperInterval > TimeSpan.Zero && (_idleTimeoutMs > 0 || _heartbeatIntervalMs > 0))
        {
            _timer = new Timer(OnTick, this, options.ReaperInterval, options.ReaperInterval);
        }
    }

    public ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0 || _timer is null)
        {
            return ValueTask.CompletedTask;
        }

        return _timer.DisposeAsync();
    }

    private static void OnTick(object? state)
    {
        var reaper = (UdpTimeoutReaper)state!;
        reaper.Scan();
    }

    private void Scan()
    {
        if (Volatile.Read(ref _disposed) != 0 ||
            Interlocked.CompareExchange(ref _scanning, 1, 0) != 0)
        {
            return;
        }

        try
        {
            if (_sessions.ActiveCount == 0)
            {
                return;
            }

            long nowTicks = Environment.TickCount64;
            UdpSessionSlot[] slots = _sessions.Slots;
            Span<byte> ping = stackalloc byte[UdpHeaderCodec.HeartbeatPacketSize];

            for (int i = 0; i < slots.Length; i++)
            {
                if (Volatile.Read(ref _disposed) != 0)
                {
                    break;
                }

                UdpSessionSlot slot = slots[i];
                if (!slot.TrySnapshotForReaper(
                        out UdpConnectionHandle handle,
                        out ulong sessionId,
                        out Socket? socket,
                        out SocketAddress? remoteAddress,
                        out long lastRecvTicks,
                        out long lastSendTicks))
                {
                    continue;
                }

                if (_idleTimeoutMs > 0 && nowTicks - lastRecvTicks >= _idleTimeoutMs)
                {
                    _disconnectCallback(handle, UdpDisconnectReason.IdleTimeout);
                    continue;
                }

                if (_heartbeatIntervalMs > 0 &&
                    socket is not null &&
                    remoteAddress is not null &&
                    nowTicks - lastSendTicks >= _heartbeatIntervalMs)
                {
                    UdpHeaderCodec.WriteHeartbeat(ping, sessionId, UdpHeaderCodec.HeartbeatPingSeq);
                    if (UdpSocketFactory.TrySendDatagram(socket, ping, remoteAddress) == UdpSendStatus.Sent)
                    {
                        slot.StampSent(nowTicks);
                    }
                }
            }
        }
        finally
        {
            Volatile.Write(ref _scanning, 0);
        }
    }
}
