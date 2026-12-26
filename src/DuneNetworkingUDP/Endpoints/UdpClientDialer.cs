using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using DuneNetworkingUDP.Buffers;
using DuneNetworkingUDP.Protocol;
using DuneNetworkingUDP.Sessions;

namespace DuneNetworkingUDP.Endpoints;

internal sealed class UdpClientDialer
{
    private readonly UdpNetworkHost _host;
    private readonly ResolvedUdpOptions _options;
    private readonly UdpSessionTable _sessions;
    private readonly DatagramSlabPool _slabPool;
    private readonly IUdpTransportCallbacks _callbacks;

    internal UdpClientDialer(
        UdpNetworkHost host,
        ResolvedUdpOptions options,
        UdpSessionTable sessions,
        DatagramSlabPool slabPool,
        IUdpTransportCallbacks callbacks)
    {
        _host = host;
        _options = options;
        _sessions = sessions;
        _slabPool = slabPool;
        _callbacks = callbacks;
    }

    internal async ValueTask<UdpConnectResult> ConnectAsync(
        string host,
        int port,
        TimeSpan connectTimeout,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(host);
        if (port is < 1 or > 65_535)
        {
            throw new ArgumentOutOfRangeException(nameof(port), port, "Port must be between 1 and 65535.");
        }

        if (connectTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(connectTimeout), connectTimeout, "connectTimeout must be positive.");
        }

        if (IPAddress.TryParse(host, out IPAddress? literalIp))
        {
            return await ConnectAsync(new IPEndPoint(literalIp, port), connectTimeout, cancellationToken)
                .ConfigureAwait(false);
        }

        if (!_host.TryEnterDial(out CancellationToken shutdownToken))
        {
            return new UdpConnectResult(UdpConnectionHandle.Invalid, SocketError.OperationAborted);
        }

        long overallDeadlineTicks = Environment.TickCount64 + Math.Max(1L, (long)Math.Min(uint.MaxValue - 1L, connectTimeout.TotalMilliseconds));

        IPAddress[] addresses;
        bool dnsTimedOut = false;
        // Cold-path BCL boundary: Dns.GetHostAddressesAsync reports resolution/cancel failures via exceptions.
        try
        {
            using var dnsCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, shutdownToken);
            if (connectTimeout.TotalMilliseconds < int.MaxValue)
            {
                dnsCts.CancelAfter((int)Math.Max(1L, (long)connectTimeout.TotalMilliseconds));
            }

            addresses = await Dns.GetHostAddressesAsync(host, dnsCts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            if (!cancellationToken.IsCancellationRequested && !shutdownToken.IsCancellationRequested)
            {
                dnsTimedOut = true;
            }
            else
            {
                return new UdpConnectResult(UdpConnectionHandle.Invalid, SocketError.OperationAborted);
            }

            addresses = [];
        }
        catch (SocketException ex)
        {
            return new UdpConnectResult(UdpConnectionHandle.Invalid, ex.SocketErrorCode);
        }
        finally
        {
            _host.ExitDialWithoutLoop();
        }

        if (dnsTimedOut)
        {
            return new UdpConnectResult(UdpConnectionHandle.Invalid, SocketError.TimedOut, TimedOut: true);
        }

        if (addresses.Length == 0)
        {
            return new UdpConnectResult(UdpConnectionHandle.Invalid, SocketError.HostNotFound);
        }

        if (addresses.Length == 1)
        {
            long remSingle = overallDeadlineTicks - Environment.TickCount64;
            if (remSingle <= 0)
            {
                return new UdpConnectResult(UdpConnectionHandle.Invalid, SocketError.TimedOut, TimedOut: true);
            }

            return await ConnectAsync(new IPEndPoint(addresses[0], port), TimeSpan.FromMilliseconds(remSingle), cancellationToken)
                .ConfigureAwait(false);
        }

        var lastResult = new UdpConnectResult(UdpConnectionHandle.Invalid, SocketError.TimedOut, TimedOut: true);

        for (int i = 0; i < addresses.Length; i++)
        {
            if (cancellationToken.IsCancellationRequested || _host.IsShuttingDown)
            {
                return new UdpConnectResult(UdpConnectionHandle.Invalid, SocketError.OperationAborted);
            }

            long remainingMs = overallDeadlineTicks - Environment.TickCount64;
            if (remainingMs <= 0)
            {
                break;
            }

            long sliceMs = Math.Max(1L, remainingMs / (addresses.Length - i));
            UdpConnectResult attempt = await ConnectAsync(
                new IPEndPoint(addresses[i], port),
                TimeSpan.FromMilliseconds(sliceMs),
                cancellationToken).ConfigureAwait(false);

            if (attempt.IsSuccess || attempt.CapacityExceeded || cancellationToken.IsCancellationRequested || _host.IsShuttingDown)
            {
                return attempt;
            }

            lastResult = attempt;
        }

        return lastResult;
    }

    internal async ValueTask<UdpConnectResult> ConnectAsync(
        IPEndPoint remoteEndPoint,
        TimeSpan connectTimeout,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(remoteEndPoint);
        if (connectTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(connectTimeout), connectTimeout, "connectTimeout must be positive.");
        }

        if (!_host.TryEnterDial(out CancellationToken shutdownToken))
        {
            return new UdpConnectResult(UdpConnectionHandle.Invalid, SocketError.OperationAborted);
        }

        UdpSessionSlot? reservedSlot = null;
        Socket? socket = null;
        CancellationTokenSource? handshakeCts = null;
        Task? loopTask = null;
        TaskCompletionSource<UdpConnectResult>? handshakeTcs = null;
        bool loopRegistered = false;

        try
        {
            if (!_sessions.TryRentSlot(out reservedSlot) || reservedSlot is null)
            {
                return new UdpConnectResult(UdpConnectionHandle.Invalid, SocketError.NoBufferSpaceAvailable, CapacityExceeded: true);
            }

            IPEndPoint normalizedRemote = UdpSocketFactory.NormalizeEndPoint(remoteEndPoint);
            socket = UdpSocketFactory.CreateConfiguredSocket(
                normalizedRemote.AddressFamily,
                _options,
                dualMode: false,
                enableLinuxReusePort: false);

            try
            {
                IPAddress bindAny = normalizedRemote.AddressFamily == AddressFamily.InterNetworkV6
                    ? IPAddress.IPv6Any
                    : IPAddress.Any;
                socket.Bind(new IPEndPoint(bindAny, 0));
            }
            catch (SocketException ex)
            {
                return new UdpConnectResult(UdpConnectionHandle.Invalid, ex.SocketErrorCode);
            }

            SocketAddress remoteAddress = normalizedRemote.Serialize();
            ulong clientNonce = GenerateNonZeroNonce();
            ushort clientMaxPayload = (ushort)_options.MaxPayloadBytes;

            handshakeTcs = new TaskCompletionSource<UdpConnectResult>(TaskCreationOptions.RunContinuationsAsynchronously);
            handshakeCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, shutdownToken);

            Socket ownedSocket = socket;
            UdpSessionSlot ownedSlot = reservedSlot;
            CancellationTokenSource ownedHandshakeCts = handshakeCts;
            TaskCompletionSource<UdpConnectResult> ownedTcs = handshakeTcs;

            loopTask = Task.Run(() => RunClientLoopAsync(
                ownedSocket,
                ownedSlot,
                remoteAddress,
                normalizedRemote,
                clientNonce,
                clientMaxPayload,
                connectTimeout,
                ownedTcs,
                ownedHandshakeCts,
                shutdownToken), CancellationToken.None);

            _host.RegisterClientLoopAndExitDial(loopTask);
            loopRegistered = true;
        }
        finally
        {
            if (!loopRegistered)
            {
                handshakeCts?.Dispose();
                socket?.Dispose();
                if (reservedSlot is not null)
                {
                    _sessions.ReturnUnusedSlot(reservedSlot.SlotIndex);
                }

                _host.ExitDialWithoutLoop();
            }
        }

        UdpConnectResult result = await handshakeTcs.Task.ConfigureAwait(false);
        if (!result.IsSuccess)
        {
            await loopTask.ConfigureAwait(false);
        }

        return result;
    }

    private async Task RunClientLoopAsync(
        Socket socket,
        UdpSessionSlot reservedSlot,
        SocketAddress targetAddress,
        IPEndPoint targetEndPoint,
        ulong clientNonce,
        ushort clientMaxPayload,
        TimeSpan connectTimeout,
        TaskCompletionSource<UdpConnectResult> handshakeTcs,
        CancellationTokenSource? handshakeCts,
        CancellationToken shutdownToken)
    {
        SocketAddress recvAddress = UdpSocketFactory.CreateReceiveAddressBuffer(socket);
        DatagramSlot? currentSlot = null;
        uint currentToken = 0;
        byte[]? fallbackScratch = null;
        bool slotActivated = false;
        ulong activeSessionId = 0;
        uint activeGen = 0;

        byte[]? cookiePacket = null;
        int cookieRetries = 0;
        long retryIntervalMs = Math.Max(20L, (long)_options.HandshakeRetryInterval.TotalMilliseconds);
        long deadlineTicks = Environment.TickCount64 + Math.Max(1L, (long)connectTimeout.TotalMilliseconds);
        long nextRetryTicks = 0;

        try
        {
            while (!shutdownToken.IsCancellationRequested && (slotActivated || !handshakeCts!.IsCancellationRequested))
            {
                if (!slotActivated)
                {
                    long now = Environment.TickCount64;
                    if (now - deadlineTicks >= 0)
                    {
                        handshakeTcs.TrySetResult(new UdpConnectResult(UdpConnectionHandle.Invalid, SocketError.TimedOut, TimedOut: true));
                        return;
                    }

                    if (now - nextRetryTicks >= 0)
                    {
                        if (cookiePacket is not null)
                        {
                            if (cookieRetries >= 3)
                            {
                                cookiePacket = null;
                                cookieRetries = 0;
                                SendHello(socket, targetAddress, clientNonce, clientMaxPayload);
                            }
                            else
                            {
                                UdpSocketFactory.TrySendDatagram(socket, cookiePacket, targetAddress);
                                cookieRetries++;
                            }
                        }
                        else
                        {
                            SendHello(socket, targetAddress, clientNonce, clientMaxPayload);
                        }

                        nextRetryTicks = now + retryIntervalMs;
                    }
                }

                if (currentSlot is null)
                {
                    _slabPool.TryRent(out currentSlot, out currentToken);
                }

                Memory<byte> recvMemory = currentSlot is not null
                    ? currentSlot.Memory
                    : (fallbackScratch ??= new byte[_options.MaxDatagramBytes]);

                int received;
                // Cold-path BCL boundary: handshake uses a per-retry linked CTS; active session catches close/cancel.
                try
                {
                    if (!slotActivated)
                    {
                        long now = Environment.TickCount64;
                        long waitMs = Math.Max(1L, Math.Min(nextRetryTicks - now, deadlineTicks - now));
                        CancellationToken handshakeToken = handshakeCts!.Token;
                        using var retryCts = CancellationTokenSource.CreateLinkedTokenSource(handshakeToken);
                        retryCts.CancelAfter((int)Math.Min(int.MaxValue, waitMs));
                        try
                        {
                            received = await socket.ReceiveFromAsync(recvMemory, SocketFlags.None, recvAddress, retryCts.Token)
                                .ConfigureAwait(false);
                        }
                        catch (OperationCanceledException) when (!handshakeToken.IsCancellationRequested)
                        {
                            continue;
                        }
                    }
                    else
                    {
                        received = await socket.ReceiveFromAsync(recvMemory, SocketFlags.None, recvAddress, shutdownToken)
                            .ConfigureAwait(false);
                    }
                }
                catch (SocketException ex) when (!shutdownToken.IsCancellationRequested &&
                                                 (slotActivated || !handshakeCts!.IsCancellationRequested) &&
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

                if (!slotActivated)
                {
                    if (!UdpSessionSlot.AddressesEqual(recvAddress, targetAddress))
                    {
                        continue;
                    }

                    if (type == UdpPacketType.CookieChallenge &&
                        cookiePacket is null &&
                        UdpHeaderCodec.TryReadCookiePacket(
                            datagram,
                            out ulong chNonce,
                            out uint timeBucket,
                            out ushort negotiatedMaxPayload,
                            out ReadOnlySpan<byte> hmacTag) &&
                        chNonce == clientNonce &&
                        negotiatedMaxPayload <= clientMaxPayload)
                    {
                        cookiePacket = new byte[UdpHeaderCodec.CookiePacketSize];
                        cookieRetries = 0;
                        UdpHeaderCodec.WriteCookiePacket(
                            cookiePacket,
                            UdpPacketType.HelloWithCookie,
                            clientNonce,
                            timeBucket,
                            negotiatedMaxPayload,
                            hmacTag);
                        UdpSocketFactory.TrySendDatagram(socket, cookiePacket, targetAddress);
                        nextRetryTicks = nowTicks + retryIntervalMs;
                    }
                    else if (type == UdpPacketType.Accept &&
                             sessionId != 0 &&
                             UdpHeaderCodec.TryReadAccept(datagram, out ulong accNonce, out ushort accMaxPayload) &&
                             accNonce == clientNonce &&
                             accMaxPayload <= clientMaxPayload)
                    {
                        SocketAddress savedTarget = UdpSessionSlot.CloneSocketAddress(targetAddress);
                        UdpConnectionHandle handle = reservedSlot.ActivateAndNotify(
                            sessionId,
                            accMaxPayload,
                            socket,
                            savedTarget,
                            targetEndPoint,
                            ownsSocket: true,
                            nowTicks,
                            _sessions,
                            _callbacks,
                            beforeOnConnected: null,
                            insertIntoMap: false);

                        activeSessionId = sessionId;
                        activeGen = handle.Generation;
                        slotActivated = true;
                        cookiePacket = null;

                        // Detach from caller's connect CancellationToken now that the session is established.
                        handshakeCts?.Dispose();
                        handshakeCts = null;

                        handshakeTcs.TrySetResult(new UdpConnectResult(handle, SocketError.Success));

                        if (!reservedSlot.IsOpen(activeGen))
                        {
                            return;
                        }
                    }

                    continue;
                }

                if (sessionId != activeSessionId)
                {
                    continue;
                }

                switch (type)
                {
                    case UdpPacketType.DataSequenced:
                    case UdpPacketType.DataUnreliable:
                        if (received <= UdpHeaderCodec.HeaderSize)
                        {
                            break;
                        }

                        DatagramSlot? deliverySlot = currentSlot;
                        uint deliveryToken = currentToken;
                        bool usingRecoveredSlot = false;
                        if (deliverySlot is null)
                        {
                            if (!_slabPool.TryRent(out deliverySlot, out deliveryToken) || deliverySlot is null)
                            {
                                _host.RecordPoolExhaustedDrop();
                                break;
                            }

                            datagram.CopyTo(deliverySlot.GetSpan(0, received));
                            usingRecoveredSlot = true;
                        }

                        UdpDeliveryMode mode = type == UdpPacketType.DataSequenced
                            ? UdpDeliveryMode.UnreliableSequenced
                            : UdpDeliveryMode.Unreliable;

                        bool consumed = reservedSlot.TryDeliverFrame(
                            activeGen,
                            socket,
                            recvAddress,
                            allowAddressMigration: false,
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

                            if (!reservedSlot.IsOpen(activeGen))
                            {
                                return;
                            }
                        }
                        else if (usingRecoveredSlot)
                        {
                            deliverySlot.Release(deliveryToken);
                        }

                        break;

                    case UdpPacketType.Heartbeat:
                        if (received == UdpHeaderCodec.HeartbeatPacketSize &&
                            (seq == UdpHeaderCodec.HeartbeatPingSeq || seq == UdpHeaderCodec.HeartbeatPongSeq) &&
                            reservedSlot.TryValidateHeartbeat(
                                activeGen,
                                socket,
                                recvAddress,
                                allowAddressMigration: false,
                                nowTicks,
                                UdpSocketFactory.NormalizeEndPoint,
                                out ulong verifiedId,
                                out Socket? replySocket,
                                out SocketAddress? replyAddress) &&
                            seq == UdpHeaderCodec.HeartbeatPingSeq &&
                            replySocket is not null &&
                            replyAddress is not null)
                        {
                            SendHeartbeatPong(replySocket, replyAddress, verifiedId, reservedSlot, nowTicks);
                        }

                        break;

                    case UdpPacketType.Disconnect:
                        if (received == UdpHeaderCodec.DisconnectPacketSize &&
                            reservedSlot.MatchesAddressForDisconnect(activeGen, recvAddress))
                        {
                            reservedSlot.BeginDisconnect(activeGen, UdpDisconnectReason.RemoteClosed, _sessions, _callbacks, sendDisconnectPacket: null);
                            return;
                        }

                        break;

                    default:
                        break;
                }
            }
        }
        finally
        {
            currentSlot?.ReleaseDirect();

            if (!slotActivated)
            {
                bool cancelled = shutdownToken.IsCancellationRequested || (handshakeCts?.IsCancellationRequested ?? false);
                handshakeTcs.TrySetResult(new UdpConnectResult(
                    UdpConnectionHandle.Invalid,
                    cancelled ? SocketError.OperationAborted : SocketError.TimedOut,
                    TimedOut: !cancelled));

                socket.Dispose();
                _sessions.ReturnUnusedSlot(reservedSlot.SlotIndex);
            }
            else if (reservedSlot.IsOpen(activeGen))
            {
                UdpDisconnectReason reason = shutdownToken.IsCancellationRequested
                    ? UdpDisconnectReason.HostShutdown
                    : UdpDisconnectReason.TransportError;
                reservedSlot.BeginDisconnect(activeGen, reason, _sessions, _callbacks, sendDisconnectPacket: null);
            }

            handshakeCts?.Dispose();
        }
    }

    private static void SendHeartbeatPong(
        Socket replySocket,
        SocketAddress replyAddress,
        ulong sessionId,
        UdpSessionSlot slot,
        long nowTicks)
    {
        Span<byte> pong = stackalloc byte[UdpHeaderCodec.HeartbeatPacketSize];
        UdpHeaderCodec.WriteHeartbeat(pong, sessionId, UdpHeaderCodec.HeartbeatPongSeq);
        if (UdpSocketFactory.TrySendDatagram(replySocket, pong, replyAddress) == UdpSendStatus.Sent)
        {
            slot.StampSent(nowTicks);
        }
    }

    private static void SendHello(Socket socket, SocketAddress targetAddress, ulong clientNonce, ushort clientMaxPayload)
    {
        Span<byte> hello = stackalloc byte[UdpHeaderCodec.MinHelloSize];
        UdpHeaderCodec.WriteHello(hello, clientNonce, clientMaxPayload);
        UdpSocketFactory.TrySendDatagram(socket, hello, targetAddress);
    }

    private static ulong GenerateNonZeroNonce()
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
