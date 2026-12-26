using System.Net;
using System.Net.Sockets;
using System.Numerics;
using System.Security.Cryptography;
using DuneNetworkingUDP.Buffers;
using DuneNetworkingUDP.Endpoints;
using DuneNetworkingUDP.Protocol;
using DuneNetworkingUDP.Sessions;

namespace DuneNetworkingUDP;

/// <summary>
/// Manages one or more bound UDP server sockets (optionally scaled with Linux <c>SO_REUSEPORT</c>)
/// running one persistent <c>ReceiveFromAsync</c> loop per socket.
/// </summary>
public sealed class UdpServerListener : IAsyncDisposable
{
    private readonly UdpNetworkHost _host;
    private readonly ResolvedUdpOptions _options;
    private readonly UdpSessionTable _sessions;
    private readonly DatagramSlabPool _slabPool;
    private readonly IUdpTransportCallbacks _callbacks;
    private readonly StatelessCookieValidator _cookieValidator;
    private readonly RecentAcceptRing _recentAccepts;
    private readonly CancellationTokenSource _cts = new();

    private readonly Socket[] _sockets;
    private readonly Task[] _receiveLoops;
    private readonly Lock _stopLock = new();
    private Task? _stopCoreTask;

    internal UdpServerListener(
        UdpNetworkHost host,
        IPEndPoint bindEndPoint,
        UdpListenerOptions listenerOptions,
        ResolvedUdpOptions options,
        UdpSessionTable sessions,
        DatagramSlabPool slabPool,
        IUdpTransportCallbacks callbacks)
    {
        ArgumentNullException.ThrowIfNull(bindEndPoint);
        ArgumentNullException.ThrowIfNull(listenerOptions);

        if (listenerOptions.ReusePortSockets < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(listenerOptions),
                listenerOptions.ReusePortSockets,
                "ReusePortSockets must be at least 1.");
        }

        _host = host;
        _options = options;
        _sessions = sessions;
        _slabPool = slabPool;
        _callbacks = callbacks;
        _cookieValidator = new StatelessCookieValidator(options.CookieRotationMs);
        int acceptCacheCapacity = Math.Clamp(
            (int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(256, options.MaxConnections)),
            256,
            4_096);
        _recentAccepts = new RecentAcceptRing(acceptCacheCapacity);

        int socketCount = UdpSocketFactory.IsLinuxReusePortSupported() ? listenerOptions.ReusePortSockets : 1;
        bool useReusePort = socketCount > 1;
        bool dualMode = listenerOptions.DualMode &&
                        bindEndPoint.AddressFamily == AddressFamily.InterNetworkV6 &&
                        bindEndPoint.Address.Equals(IPAddress.IPv6Any);

        var created = new Socket[socketCount];
        try
        {
            int boundPort = bindEndPoint.Port;
            for (int i = 0; i < socketCount; i++)
            {
                Socket socket = UdpSocketFactory.CreateConfiguredSocket(
                    bindEndPoint.AddressFamily,
                    options,
                    dualMode,
                    useReusePort);
                created[i] = socket;

                var targetEp = i == 0
                    ? bindEndPoint
                    : new IPEndPoint(bindEndPoint.Address, boundPort);
                socket.Bind(targetEp);

                if (i == 0 && socket.LocalEndPoint is IPEndPoint localEp)
                {
                    BoundEndPoint = UdpSocketFactory.NormalizeEndPoint(localEp);
                    boundPort = localEp.Port;
                }
            }
        }
        catch
        {
            for (int i = 0; i < created.Length; i++)
            {
                created[i]?.Dispose();
            }

            _cts.Dispose();
            throw;
        }

        BoundEndPoint ??= UdpSocketFactory.NormalizeEndPoint(bindEndPoint);
        _sockets = created;
        _receiveLoops = new Task[socketCount];
        for (int i = 0; i < socketCount; i++)
        {
            Socket socket = _sockets[i];
            _receiveLoops[i] = Task.Run(() => RunReceiveLoopAsync(socket, _cts.Token));
        }
    }

    /// <summary>Gets the concrete local endpoint bound by this listener.</summary>
    public IPEndPoint BoundEndPoint { get; }

    /// <summary>Gets the number of bound UDP sockets serving this listener.</summary>
    public int SocketCount => _sockets.Length;

    /// <summary>Stops all receive loops and disposes every bound socket cleanly.</summary>
    public ValueTask StopAsync()
    {
        Task core;
        using (_stopLock.EnterScope())
        {
            _stopCoreTask ??= StopCoreAsync();
            core = _stopCoreTask;
        }

        return new ValueTask(core);
    }

    private async Task StopCoreAsync()
    {
        await _cts.CancelAsync().ConfigureAwait(false);
        for (int i = 0; i < _sockets.Length; i++)
        {
            _sockets[i].Dispose();
        }

        await Task.WhenAll(_receiveLoops).ConfigureAwait(false);
        _cts.Dispose();
        _host.UnregisterListener(this);
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync() => StopAsync();

    private async Task RunReceiveLoopAsync(Socket socket, CancellationToken ct)
    {
        SocketAddress recvAddress = UdpSocketFactory.CreateReceiveAddressBuffer(socket);
        byte[]? fallbackScratch = null;
        DatagramSlot? currentSlot = null;
        uint currentToken = 0;

        try
        {
            while (!ct.IsCancellationRequested)
            {
                if (currentSlot is null)
                {
                    _slabPool.TryRent(out currentSlot, out currentToken);
                }

                Memory<byte> recvMemory = currentSlot is not null
                    ? currentSlot.Memory
                    : (fallbackScratch ??= new byte[_options.MaxDatagramBytes]);

                int received;
                // Cold-path BCL boundary: Socket.ReceiveFromAsync signals transient ICMP/MTU errors and shutdown via exceptions.
                try
                {
                    received = await socket.ReceiveFromAsync(recvMemory, SocketFlags.None, recvAddress, ct)
                        .ConfigureAwait(false);
                }
                catch (SocketException ex) when (!ct.IsCancellationRequested &&
                                                 UdpSocketFactory.IsTransientReceiveError(ex.SocketErrorCode))
                {
                    continue;
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (ObjectDisposedException)
                {
                    break;
                }
                catch (SocketException)
                {
                    break;
                }

                if (received < UdpHeaderCodec.HeaderSize || received > _options.MaxDatagramBytes)
                {
                    continue;
                }

                ReadOnlySpan<byte> datagram = recvMemory.Span[..received];
                if (!UdpHeaderCodec.TryReadHeader(datagram, out UdpPacketType type, out ulong sessionId, out uint seq))
                {
                    continue;
                }

                long nowTicks = Environment.TickCount64;
                switch (type)
                {
                    case UdpPacketType.DataSequenced:
                    case UdpPacketType.DataUnreliable:
                        if (received <= UdpHeaderCodec.HeaderSize)
                        {
                            break;
                        }

                        if (_sessions.TryLookupBySessionId(sessionId, out UdpSessionSlot? dataSlot, out uint dataGen) &&
                            dataSlot is not null)
                        {
                            UdpDeliveryMode mode = type == UdpPacketType.DataSequenced
                                ? UdpDeliveryMode.UnreliableSequenced
                                : UdpDeliveryMode.Unreliable;

                            DatagramSlot? deliverySlot = currentSlot;
                            uint deliveryToken = currentToken;
                            bool usingRecoveredSlot = false;
                            if (deliverySlot is null)
                            {
                                // Cold-path recovery: if the pool recovered while waiting in fallbackScratch, copy this datagram into a fresh slot.
                                if (!_slabPool.TryRent(out deliverySlot, out deliveryToken) || deliverySlot is null)
                                {
                                    _host.RecordPoolExhaustedDrop();
                                    break;
                                }

                                datagram.CopyTo(deliverySlot.GetSpan(0, received));
                                usingRecoveredSlot = true;
                            }

                            bool consumed = dataSlot.TryDeliverFrame(
                                dataGen,
                                socket,
                                recvAddress,
                                _options.AllowAddressMigration,
                                mode,
                                seq,
                                nowTicks,
                                deliverySlot,
                                deliveryToken,
                                received - UdpHeaderCodec.HeaderSize,
                                _sessions,
                                _callbacks,
                                UdpSocketFactory.NormalizeEndPoint);

                            if (consumed)
                            {
                                if (!usingRecoveredSlot)
                                {
                                    currentSlot = null;
                                    currentToken = 0;
                                }
                            }
                            else if (usingRecoveredSlot)
                            {
                                deliverySlot.Release(deliveryToken);
                            }
                        }

                        break;

                    case UdpPacketType.Heartbeat:
                        HandleHeartbeat(socket, recvAddress, sessionId, seq, received, nowTicks);
                        break;

                    case UdpPacketType.Hello:
                        HandleHello(socket, recvAddress, datagram, nowTicks);
                        break;

                    case UdpPacketType.HelloWithCookie:
                        HandleHelloWithCookie(socket, recvAddress, datagram, nowTicks);
                        break;

                    case UdpPacketType.Disconnect:
                        HandleDisconnect(recvAddress, datagram, sessionId, received);
                        break;

                    default:
                        break;
                }
            }
        }
        finally
        {
            currentSlot?.ReleaseDirect();
        }
    }

    private void HandleHeartbeat(
        Socket socket,
        SocketAddress recvAddress,
        ulong sessionId,
        uint seq,
        int received,
        long nowTicks)
    {
        if (received != UdpHeaderCodec.HeartbeatPacketSize ||
            (seq != UdpHeaderCodec.HeartbeatPingSeq && seq != UdpHeaderCodec.HeartbeatPongSeq))
        {
            return;
        }

        if (!_sessions.TryLookupBySessionId(sessionId, out UdpSessionSlot? slot, out uint gen) || slot is null)
        {
            return;
        }

        if (!slot.TryValidateHeartbeat(
                gen,
                socket,
                recvAddress,
                _options.AllowHeartbeatMigration,
                nowTicks,
                UdpSocketFactory.NormalizeEndPoint,
                out ulong verifiedSessionId,
                out Socket? replySocket,
                out SocketAddress? replyAddress))
        {
            return;
        }

        if (seq == UdpHeaderCodec.HeartbeatPingSeq && replySocket is not null && replyAddress is not null)
        {
            Span<byte> pong = stackalloc byte[UdpHeaderCodec.HeartbeatPacketSize];
            UdpHeaderCodec.WriteHeartbeat(pong, verifiedSessionId, UdpHeaderCodec.HeartbeatPongSeq);
            if (UdpSocketFactory.TrySendDatagram(replySocket, pong, replyAddress) == UdpSendStatus.Sent)
            {
                slot.StampSent(nowTicks);
            }
        }
    }

    private void HandleHello(Socket socket, SocketAddress recvAddress, ReadOnlySpan<byte> datagram, long nowTicks)
    {
        if (!UdpHeaderCodec.TryReadHello(datagram, out ulong clientNonce, out ushort clientMaxPayload))
        {
            return;
        }

        ushort negotiatedMaxPayload = (ushort)Math.Min(clientMaxPayload, _options.MaxPayloadBytes);
        ReadOnlySpan<byte> addrBytes = recvAddress.Buffer.Span[..recvAddress.Size];

        if (_options.RequireHandshakeCookie)
        {
            Span<byte> challenge = stackalloc byte[UdpHeaderCodec.CookiePacketSize];
            _cookieValidator.WriteChallenge(challenge, addrBytes, clientNonce, negotiatedMaxPayload);
            UdpSocketFactory.TrySendDatagram(socket, challenge, recvAddress);
            return;
        }

        ActivateOrResendAccept(socket, recvAddress, addrBytes, clientNonce, negotiatedMaxPayload, nowTicks);
    }

    private void HandleHelloWithCookie(Socket socket, SocketAddress recvAddress, ReadOnlySpan<byte> datagram, long nowTicks)
    {
        if (!UdpHeaderCodec.TryReadCookiePacket(
                datagram,
                out ulong clientNonce,
                out uint timeBucket,
                out ushort negotiatedMaxPayload,
                out ReadOnlySpan<byte> hmacTag))
        {
            return;
        }

        if (negotiatedMaxPayload > _options.MaxPayloadBytes)
        {
            return;
        }

        ReadOnlySpan<byte> addrBytes = recvAddress.Buffer.Span[..recvAddress.Size];
        if (!_cookieValidator.ValidateCookie(addrBytes, clientNonce, timeBucket, negotiatedMaxPayload, hmacTag))
        {
            return;
        }

        ActivateOrResendAccept(socket, recvAddress, addrBytes, clientNonce, negotiatedMaxPayload, nowTicks);
    }

    private void ActivateOrResendAccept(
        Socket socket,
        SocketAddress recvAddress,
        ReadOnlySpan<byte> addrBytes,
        ulong clientNonce,
        ushort negotiatedMaxPayload,
        long nowTicks)
    {
        if (_recentAccepts.TryFind(
                addrBytes,
                clientNonce,
                nowTicks,
                out ulong existingSessionId,
                out ushort existingMaxPayload,
                out int existingSlotIndex,
                out uint existingGen))
        {
            UdpSessionSlot? existingSlot = _sessions.GetSlot(new UdpConnectionHandle(existingSlotIndex, existingGen));
            if (existingSlot is not null && existingSlot.IsOpen(existingGen))
            {
                SendAccept(existingSessionId, clientNonce, existingMaxPayload, socket, recvAddress);
                return;
            }
        }

        if (!_sessions.TryRentSlot(out UdpSessionSlot? slot) || slot is null)
        {
            return;
        }

        ulong sessionId = GenerateNonZeroSessionId();
        SocketAddress clonedAddress = UdpSessionSlot.CloneSocketAddress(recvAddress);
        IPEndPoint remoteEndPoint = UdpSocketFactory.NormalizeEndPoint(clonedAddress);
        long expiresTicks = nowTicks + Math.Max(5_000L, _options.CookieRotationMs);

        slot.ActivateAndNotify(
            sessionId,
            negotiatedMaxPayload,
            socket,
            clonedAddress,
            remoteEndPoint,
            ownsSocket: false,
            nowTicks,
            _sessions,
            _callbacks,
            (handle, sid, maxPay, sock, addr) =>
            {
                _recentAccepts.Record(
                    addr.Buffer.Span[..addr.Size],
                    clientNonce,
                    sid,
                    maxPay,
                    handle.SlotIndex,
                    handle.Generation,
                    nowTicks,
                    expiresTicks);
                SendAccept(sid, clientNonce, maxPay, sock, addr);
            });
    }

    private void HandleDisconnect(SocketAddress recvAddress, ReadOnlySpan<byte> datagram, ulong sessionId, int received)
    {
        if (received != UdpHeaderCodec.DisconnectPacketSize)
        {
            return;
        }

        if (!_sessions.TryLookupBySessionId(sessionId, out UdpSessionSlot? slot, out uint gen) || slot is null)
        {
            return;
        }

        if (!slot.MatchesAddressForDisconnect(gen, recvAddress))
        {
            return;
        }

        slot.BeginDisconnect(gen, UdpDisconnectReason.RemoteClosed, _sessions, _callbacks, sendDisconnectPacket: null);
    }

    private static void SendAccept(
        ulong sessionId,
        ulong clientNonce,
        ushort negotiatedMaxPayload,
        Socket socket,
        SocketAddress remoteAddress)
    {
        Span<byte> accept = stackalloc byte[UdpHeaderCodec.AcceptPacketSize];
        UdpHeaderCodec.WriteAccept(accept, sessionId, clientNonce, negotiatedMaxPayload);
        UdpSocketFactory.TrySendDatagram(socket, accept, remoteAddress);
    }

    private static ulong GenerateNonZeroSessionId()
    {
        Span<byte> bytes = stackalloc byte[8];
        ulong value;
        do
        {
            RandomNumberGenerator.Fill(bytes);
            value = BitConverter.ToUInt64(bytes);
        }
        while (value == 0);

        return value;
    }
}
