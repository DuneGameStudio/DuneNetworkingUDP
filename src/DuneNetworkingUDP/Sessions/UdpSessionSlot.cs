using System.Net;
using System.Net.Sockets;
using DuneNetworkingUDP.Buffers;
using DuneNetworkingUDP.Protocol;

namespace DuneNetworkingUDP.Sessions;

internal sealed class UdpSessionSlot
{
    private readonly Lock _callbackGate = new();
    private readonly Lock _stateLock = new();
    private readonly Lock _sendOrderLock = new();

    private long _stateWord; // [32b Generation | 31b unused | 1b OpenBit]
    private uint _generation;
    private bool _open;
    private bool _inCallback;
    private bool _disconnectFired;
    private int _disconnectPendingOps;
    private Socket? _closingOwnedSocket;
    private bool _mappedInTable;
    private UdpDisconnectReason _pendingDisconnectReason;

    private ulong _sessionId;
    private ushort _negotiatedMaxPayload;
    private Socket? _boundSocket;
    private SocketAddress? _remoteAddress;
    private EndPoint? _cachedRemoteEndPoint;
    private object? _tag;
    private bool _ownsSocket;

    private int _unreliableSendSeq;
    private int _sequencedSendSeq;
    private ReplayWindow64 _replayWindow;

    private long _lastRecvTicks;
    private long _lastSendTicks;

    internal UdpSessionSlot(int slotIndex)
    {
        SlotIndex = slotIndex;
    }

    internal int SlotIndex { get; }

    internal bool IsOpen(uint generation)
    {
        return generation != 0 &&
               Volatile.Read(ref _stateWord) == (((long)generation << 32) | 1L);
    }

    internal object? GetTag(uint generation)
    {
        if (generation == 0)
        {
            return null;
        }

        using (_stateLock.EnterScope())
        {
            return _generation == generation ? _tag : null;
        }
    }

    internal void SetTag(uint generation, object? value)
    {
        if (generation == 0)
        {
            return;
        }

        using (_stateLock.EnterScope())
        {
            if (_generation == generation)
            {
                _tag = value;
            }
        }
    }

    internal bool TryGetTag(uint generation, out object? tag)
    {
        if (generation == 0)
        {
            tag = null;
            return false;
        }

        using (_stateLock.EnterScope())
        {
            if (_generation == generation)
            {
                tag = _tag;
                return true;
            }

            tag = null;
            return false;
        }
    }

    internal bool TrySetTag(uint generation, object? tag)
    {
        if (generation == 0)
        {
            return false;
        }

        using (_stateLock.EnterScope())
        {
            if (_generation == generation)
            {
                _tag = tag;
                return true;
            }

            return false;
        }
    }

    internal int GetNegotiatedMaxPayload(uint generation)
    {
        if (generation == 0)
        {
            return 0;
        }

        using (_stateLock.EnterScope())
        {
            return _generation == generation && _open ? _negotiatedMaxPayload : 0;
        }
    }

    internal bool TryGetSendTarget(
        uint generation,
        out ulong sessionId,
        out ushort negotiatedMaxPayload,
        out Socket? socket,
        out SocketAddress? remoteAddress)
    {
        if (generation == 0 || Volatile.Read(ref _stateWord) != (((long)generation << 32) | 1L))
        {
            sessionId = 0;
            negotiatedMaxPayload = 0;
            socket = null;
            remoteAddress = null;
            return false;
        }

        sessionId = Volatile.Read(ref _sessionId);
        negotiatedMaxPayload = Volatile.Read(ref _negotiatedMaxPayload);
        socket = Volatile.Read(ref _boundSocket);
        remoteAddress = Volatile.Read(ref _remoteAddress);
        if (socket is null || remoteAddress is null || sessionId == 0 ||
            Volatile.Read(ref _stateWord) != (((long)generation << 32) | 1L))
        {
            sessionId = 0;
            negotiatedMaxPayload = 0;
            socket = null;
            remoteAddress = null;
            return false;
        }

        return true;
    }

    internal void StampSent(long nowTicks) => Volatile.Write(ref _lastSendTicks, nowTicks);

    /// <summary>
    /// Verifies session generation/liveness, invokes <paramref name="writer"/>, stamps the header sequence number,
    /// and invokes non-blocking <c>SendTo</c> under the per-session send lock so concurrent threads sending on the
    /// same handle preserve exact payload serialization/encryption order relative to wire sequence order and cannot
    /// touch a recycled generation.
    /// </summary>
    internal UdpSendStatus WriteStampAndSend<TWriter>(
        uint expectedGeneration,
        UdpPacketType packetType,
        UdpDeliveryMode mode,
        ulong sessionId,
        int maxPayloadLength,
        Socket socket,
        SocketAddress remoteAddress,
        scoped Span<byte> frame,
        ref TWriter writer)
        where TWriter : IUdpFrameWriter, allows ref struct
    {
        using (_sendOrderLock.EnterScope())
        {
            if (expectedGeneration == 0 ||
                Volatile.Read(ref _stateWord) != (((long)expectedGeneration << 32) | 1L))
            {
                return UdpSendStatus.Closed;
            }

            Socket? currentSocket = Volatile.Read(ref _boundSocket) ?? socket;
            SocketAddress? currentAddr = Volatile.Read(ref _remoteAddress) ?? remoteAddress;
            if (currentSocket is null || currentAddr is null)
            {
                return UdpSendStatus.Closed;
            }

            int bytesWritten = writer.Write(frame.Slice(UdpHeaderCodec.HeaderSize, maxPayloadLength));
            if (bytesWritten < 1 || bytesWritten > maxPayloadLength)
            {
                return UdpSendStatus.InvalidWriterLength;
            }

            uint seq = mode == UdpDeliveryMode.UnreliableSequenced
                ? unchecked((uint)(++_sequencedSendSeq))
                : unchecked((uint)(++_unreliableSendSeq));
            UdpHeaderCodec.WriteHeader(frame, packetType, sessionId, seq);
            UdpSendStatus status = DuneNetworkingUDP.Endpoints.UdpSocketFactory.TrySendDatagram(
                currentSocket,
                frame[..(UdpHeaderCodec.HeaderSize + bytesWritten)],
                currentAddr);

            if (status == UdpSendStatus.Sent)
            {
                Volatile.Write(ref _lastSendTicks, Environment.TickCount64);
            }

            return status;
        }
    }

    internal bool TrySnapshotForReaper(
        out UdpConnectionHandle handle,
        out ulong sessionId,
        out Socket? socket,
        out SocketAddress? remoteAddress,
        out long lastRecvTicks,
        out long lastSendTicks)
    {
        using (_stateLock.EnterScope())
        {
            if (!_open || _generation == 0)
            {
                handle = UdpConnectionHandle.Invalid;
                sessionId = 0;
                socket = null;
                remoteAddress = null;
                lastRecvTicks = 0;
                lastSendTicks = 0;
                return false;
            }

            handle = new UdpConnectionHandle(SlotIndex, _generation);
            sessionId = _sessionId;
            socket = _boundSocket;
            remoteAddress = _remoteAddress;
            lastRecvTicks = Volatile.Read(ref _lastRecvTicks);
            lastSendTicks = Volatile.Read(ref _lastSendTicks);
            return true;
        }
    }

    /// <summary>
    /// Initializes the slot, invokes an optional post-insert action (e.g. server sends Accept),
    /// then delivers OnConnected while holding the per-slot callback gate.
    /// </summary>
    internal UdpConnectionHandle ActivateAndNotify(
        ulong sessionId,
        ushort negotiatedMaxPayload,
        Socket socket,
        SocketAddress remoteAddress,
        EndPoint remoteEndPoint,
        bool ownsSocket,
        long nowTicks,
        UdpSessionTable table,
        IUdpTransportCallbacks callbacks,
        Action<UdpConnectionHandle, ulong, ushort, Socket, SocketAddress>? beforeOnConnected,
        bool insertIntoMap = true)
    {
        using (_callbackGate.EnterScope())
        {
            uint gen;
            using (_sendOrderLock.EnterScope())
            {
                using (_stateLock.EnterScope())
                {
                    gen = _generation + 1;
                    if (gen == 0)
                    {
                        gen = 1;
                    }

                    _generation = gen;
                    _open = true;
                    _inCallback = true;
                    _disconnectFired = false;
                    _disconnectPendingOps = 0;
                    _closingOwnedSocket = null;
                    _mappedInTable = insertIntoMap;
                    _pendingDisconnectReason = UdpDisconnectReason.None;
                    _sessionId = sessionId;
                    _negotiatedMaxPayload = negotiatedMaxPayload;
                    _boundSocket = socket;
                    _remoteAddress = remoteAddress;
                    _cachedRemoteEndPoint = remoteEndPoint;
                    _ownsSocket = ownsSocket;
                    _tag = null;
                    _unreliableSendSeq = 0;
                    _sequencedSendSeq = 0;
                    _replayWindow.Reset();
                    Volatile.Write(ref _lastRecvTicks, nowTicks);
                    Volatile.Write(ref _lastSendTicks, nowTicks);
                    Volatile.Write(ref _stateWord, ((long)gen << 32) | 1L);
                }
            }

            if (insertIntoMap)
            {
                table.InsertMapping(sessionId, SlotIndex, gen);
            }

            var handle = new UdpConnectionHandle(SlotIndex, gen);
            beforeOnConnected?.Invoke(handle, sessionId, negotiatedMaxPayload, socket, remoteAddress);

            var ctx = new UdpConnectionContext(this, handle, remoteEndPoint);
            try
            {
                callbacks.OnConnected(ctx);
            }
            finally
            {
                FinishCallbackAndMaybeDisconnect(gen, table, callbacks);
            }

            return handle;
        }
    }

    /// <summary>
    /// Enforces negotiated payload bounds, validates peer address and sequence/replay filter before migrating
    /// or refreshing idle timestamps, and if accepted transfers <paramref name="slot"/> ownership into OnFrame.
    /// Returns true if the caller must rent a replacement DatagramSlot; false if caller retains and reuses it.
    /// </summary>
    internal bool TryDeliverFrame(
        uint expectedGeneration,
        Socket receiveSocket,
        SocketAddress receiveAddress,
        bool allowAddressMigration,
        UdpDeliveryMode mode,
        uint seq,
        long nowTicks,
        DatagramSlot slot,
        uint slotToken,
        int payloadLength,
        UdpSessionTable table,
        IUdpTransportCallbacks callbacks,
        Func<SocketAddress, EndPoint> endPointFactory)
    {
        using (_callbackGate.EnterScope())
        {
            EndPoint? remoteEndPoint;
            ReplayWindow64 nextWindow;
            bool sameAddress;
            using (_stateLock.EnterScope())
            {
                if (_generation != expectedGeneration || !_open)
                {
                    return false;
                }

                if (payloadLength <= 0 || payloadLength > _negotiatedMaxPayload)
                {
                    return false;
                }

                SocketAddress? currentAddr = _remoteAddress;
                sameAddress = currentAddr is not null && AddressesEqual(currentAddr, receiveAddress);
                if (!sameAddress && !allowAddressMigration)
                {
                    return false;
                }

                nextWindow = _replayWindow;
                bool accepted = mode == UdpDeliveryMode.UnreliableSequenced
                    ? nextWindow.TryAcceptSequenced(seq)
                    : nextWindow.TryAcceptUnreliable(seq);

                if (!accepted)
                {
                    return false;
                }

                _inCallback = true;
                remoteEndPoint = _cachedRemoteEndPoint;
            }

            var handle = new UdpConnectionHandle(SlotIndex, expectedGeneration);
            var preAuthCtx = new UdpConnectionContext(this, handle, remoteEndPoint);
            EndPoint? deliveryEndPoint = remoteEndPoint;
            try
            {
                Span<byte> payloadSpan = slot.GetSpan(UdpHeaderCodec.HeaderSize, payloadLength);
                bool authenticated = callbacks.TryAuthenticateFrame(preAuthCtx, payloadSpan, mode, out int authenticatedLength);
                if (!authenticated || (uint)authenticatedLength > (uint)payloadLength)
                {
                    return false;
                }

                // Commit replay window, address migration, and idle timestamp only after authentication succeeds.
                using (_stateLock.EnterScope())
                {
                    if (_generation != expectedGeneration || !_open)
                    {
                        return false;
                    }

                    _replayWindow = nextWindow;

                    if (!sameAddress)
                    {
                        SocketAddress migrated = CloneSocketAddress(receiveAddress);
                        EndPoint migratedEp = endPointFactory(migrated);
                        Volatile.Write(ref _remoteAddress, migrated);
                        Volatile.Write(ref _boundSocket, receiveSocket);
                        _cachedRemoteEndPoint = migratedEp;
                        deliveryEndPoint = migratedEp;
                    }
                    else if (!ReferenceEquals(_boundSocket, receiveSocket))
                    {
                        Volatile.Write(ref _boundSocket, receiveSocket);
                    }

                    Volatile.Write(ref _lastRecvTicks, nowTicks);
                }

                var lease = new UdpFrameLease(slot, slotToken, UdpHeaderCodec.HeaderSize, authenticatedLength);
                var ctx = new UdpConnectionContext(this, handle, deliveryEndPoint);
                callbacks.OnFrame(ctx, lease, mode);
                return true;
            }
            finally
            {
                FinishCallbackAndMaybeDisconnect(expectedGeneration, table, callbacks);
            }
        }
    }

    internal bool TryValidateHeartbeat(
        uint expectedGeneration,
        Socket receiveSocket,
        SocketAddress receiveAddress,
        bool allowAddressMigration,
        long nowTicks,
        Func<SocketAddress, EndPoint> endPointFactory,
        out ulong sessionId,
        out Socket? replySocket,
        out SocketAddress? replyAddress)
    {
        using (_stateLock.EnterScope())
        {
            if (_generation != expectedGeneration || !_open)
            {
                sessionId = 0;
                replySocket = null;
                replyAddress = null;
                return false;
            }

            SocketAddress? currentAddr = _remoteAddress;
            bool sameAddress = currentAddr is not null && AddressesEqual(currentAddr, receiveAddress);
            if (!sameAddress)
            {
                if (!allowAddressMigration)
                {
                    sessionId = 0;
                    replySocket = null;
                    replyAddress = null;
                    return false;
                }

                SocketAddress migrated = CloneSocketAddress(receiveAddress);
                EndPoint migratedEp = endPointFactory(migrated);
                Volatile.Write(ref _remoteAddress, migrated);
                Volatile.Write(ref _boundSocket, receiveSocket);
                _cachedRemoteEndPoint = migratedEp;
            }
            else if (!ReferenceEquals(_boundSocket, receiveSocket))
            {
                Volatile.Write(ref _boundSocket, receiveSocket);
            }

            Volatile.Write(ref _lastRecvTicks, nowTicks);
            sessionId = _sessionId;
            replySocket = _boundSocket;
            replyAddress = _remoteAddress;
            return true;
        }
    }

    internal bool MatchesAddressForDisconnect(uint expectedGeneration, SocketAddress receiveAddress)
    {
        using (_stateLock.EnterScope())
        {
            if (_generation != expectedGeneration || !_open)
            {
                return false;
            }

            return _remoteAddress is not null && AddressesEqual(_remoteAddress, receiveAddress);
        }
    }

    /// <summary>
    /// Marks the session closed if open, removes it from the SessionId map, sends best-effort Disconnect if requested,
    /// and delivers OnDisconnected either immediately (when not inside a callback) or when the active callback exits.
    /// </summary>
    internal bool BeginDisconnect(
        uint expectedGeneration,
        UdpDisconnectReason reason,
        UdpSessionTable table,
        IUdpTransportCallbacks callbacks,
        Action<ulong, Socket, SocketAddress, UdpDisconnectReason>? sendDisconnectPacket)
    {
        if (expectedGeneration == 0)
        {
            return false;
        }

        ulong sessionId;
        Socket? socket;
        SocketAddress? remoteAddress;
        bool fireHere;
        bool removeFromMap;
        bool shouldSendPacket;

        using (_stateLock.EnterScope())
        {
            if (_generation != expectedGeneration || !_open)
            {
                return false;
            }

            _open = false;
            _pendingDisconnectReason = reason;
            Volatile.Write(ref _stateWord, (long)expectedGeneration << 32);

            sessionId = _sessionId;
            socket = _boundSocket;
            remoteAddress = _remoteAddress;
            removeFromMap = _mappedInTable;
            _mappedInTable = false;

            shouldSendPacket =
                sendDisconnectPacket is not null &&
                reason != UdpDisconnectReason.RemoteClosed &&
                socket is not null &&
                remoteAddress is not null &&
                sessionId != 0;

            _closingOwnedSocket = _ownsSocket ? socket : null;
            _disconnectPendingOps = shouldSendPacket ? 2 : 1;

            fireHere = !_inCallback && !_disconnectFired;
            if (fireHere)
            {
                _disconnectFired = true;
            }
        }

        if (removeFromMap)
        {
            table.RemoveMapping(sessionId, SlotIndex, expectedGeneration);
        }

        if (shouldSendPacket)
        {
            try
            {
                sendDisconnectPacket!(sessionId, socket!, remoteAddress!, reason);
            }
            finally
            {
                CompleteDisconnectOp(expectedGeneration, table);
            }
        }

        if (fireHere)
        {
            using (_callbackGate.EnterScope())
            {
                FireDisconnectedAndRecycle(expectedGeneration, reason, table, callbacks);
            }
        }

        return true;
    }

    private void FinishCallbackAndMaybeDisconnect(
        uint expectedGeneration,
        UdpSessionTable table,
        IUdpTransportCallbacks callbacks)
    {
        bool shouldFireDisconnect;
        UdpDisconnectReason reason;

        using (_stateLock.EnterScope())
        {
            _inCallback = false;
            shouldFireDisconnect = _generation == expectedGeneration && !_open && !_disconnectFired;
            if (shouldFireDisconnect)
            {
                _disconnectFired = true;
                reason = _pendingDisconnectReason;
            }
            else
            {
                reason = UdpDisconnectReason.None;
            }
        }

        if (shouldFireDisconnect)
        {
            FireDisconnectedAndRecycle(expectedGeneration, reason, table, callbacks);
        }
    }

    private void FireDisconnectedAndRecycle(
        uint expectedGeneration,
        UdpDisconnectReason reason,
        UdpSessionTable table,
        IUdpTransportCallbacks callbacks)
    {
        EndPoint? ep;
        using (_stateLock.EnterScope())
        {
            ep = _cachedRemoteEndPoint;
        }

        var ctx = new UdpConnectionContext(this, new UdpConnectionHandle(SlotIndex, expectedGeneration), ep);
        try
        {
            callbacks.OnDisconnected(ctx, reason);
        }
        finally
        {
            CompleteDisconnectOp(expectedGeneration, table);
        }
    }

    private void CompleteDisconnectOp(uint expectedGeneration, UdpSessionTable table)
    {
        Socket? socketToClose = null;
        bool shouldRecycle = false;

        using (_stateLock.EnterScope())
        {
            if (_generation != expectedGeneration)
            {
                return;
            }

            if (--_disconnectPendingOps == 0)
            {
                socketToClose = _closingOwnedSocket;
                _closingOwnedSocket = null;
                _tag = null;
                _sessionId = 0;
                _negotiatedMaxPayload = 0;
                _boundSocket = null;
                _remoteAddress = null;
                _cachedRemoteEndPoint = null;
                _ownsSocket = false;
                _mappedInTable = false;
                _replayWindow.Reset();
                uint nextGen = _generation + 1;
                if (nextGen == 0)
                {
                    nextGen = 1;
                }

                _generation = nextGen;
                Volatile.Write(ref _stateWord, (long)nextGen << 32);
                shouldRecycle = true;
            }
        }

        if (shouldRecycle)
        {
            socketToClose?.Dispose();
            table.RecycleSlot(SlotIndex);
        }
    }

    internal static bool AddressesEqual(SocketAddress a, SocketAddress b)
    {
        int size = a.Size;
        return size == b.Size && a.Buffer.Span[..size].SequenceEqual(b.Buffer.Span[..size]);
    }

    internal static SocketAddress CloneSocketAddress(SocketAddress source)
    {
        var copy = new SocketAddress(source.Family, source.Size);
        source.Buffer.Span[..source.Size].CopyTo(copy.Buffer.Span);
        return copy;
    }
}
