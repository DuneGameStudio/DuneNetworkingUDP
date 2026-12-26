using System.Net;
using System.Net.Sockets;
using DuneNetworkingUDP.Buffers;
using DuneNetworkingUDP.Endpoints;
using DuneNetworkingUDP.Protocol;
using DuneNetworkingUDP.Sessions;
using DuneNetworkingUDP.Timeouts;

namespace DuneNetworkingUDP;

/// <summary>
/// Standalone, zero-copy, zero-steady-state-allocation unreliable and unreliable-sequenced UDP host.
/// Supports both server listeners and outbound client dials with zero external dependencies.
/// </summary>
public sealed class UdpNetworkHost : IAsyncDisposable
{
    private const int StackSendThresholdBytes = 2_048;

    private readonly ResolvedUdpOptions _options;
    private readonly IUdpTransportCallbacks _callbacks;
    private readonly UdpSessionTable _sessions;
    private readonly DatagramSlabPool _slabPool;
    private readonly UdpClientDialer _dialer;
    private readonly UdpTimeoutReaper _reaper;
    private readonly CancellationTokenSource _shutdownCts = new();

    private readonly Lock _lifecycleLock = new();
    private readonly List<UdpServerListener> _listeners = [];
    private readonly List<Task> _clientLoops = [];
    private int _inFlightDials;
    private int _inFlightListenerStarts;
    private TaskCompletionSource? _dialsDrainedTcs;
    private TaskCompletionSource? _listenerStartsDrainedTcs;
    private Task? _shutdownCoreTask;
    private int _shuttingDown;
    private long _poolExhaustedDrops;

    /// <summary>
    /// Creates a new <see cref="UdpNetworkHost"/> with the supplied configuration and callback sink.
    /// </summary>
    /// <param name="options">Host configuration options.</param>
    /// <param name="callbacks">Sequential per-session event sink.</param>
    public UdpNetworkHost(UdpNetworkHostOptions options, IUdpTransportCallbacks callbacks)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(callbacks);

        _options = options.ResolveAndValidate();
        _callbacks = callbacks;
        _sessions = new UdpSessionTable(_options.MaxConnections);
        _slabPool = new DatagramSlabPool(
            _options.MaxDatagramBytes,
            _options.MaxDatagramSlots,
            _options.PreAllocatedDatagramSlots);
        _dialer = new UdpClientDialer(this, _options, _sessions, _slabPool, _callbacks);
        _reaper = new UdpTimeoutReaper(_options, _sessions, Disconnect);
    }

    /// <summary>Gets the number of currently active (or connecting) UDP sessions.</summary>
    public int ActiveConnectionCount => _sessions.ActiveCount;

    /// <summary>Gets the host's configured maximum payload size in bytes per datagram.</summary>
    public int MaxPayloadBytes => _options.MaxPayloadBytes;

    /// <summary>Gets the number of inbound data datagrams dropped due to datagram slab pool exhaustion.</summary>
    public long PoolExhaustedDrops => Volatile.Read(ref _poolExhaustedDrops);

    internal void RecordPoolExhaustedDrop()
    {
        Interlocked.Increment(ref _poolExhaustedDrops);
        _options.OnDatagramPoolExhausted?.Invoke();
    }

    internal CancellationToken ShutdownToken => _shutdownCts.Token;

    internal bool IsShuttingDown => Volatile.Read(ref _shuttingDown) != 0;

    internal DatagramSlabPool SlabPool => _slabPool;

    internal UdpSessionTable SessionTable => _sessions;

    /// <summary>
    /// Starts a UDP listener bound to <paramref name="bindEndPoint"/>.
    /// </summary>
    /// <param name="bindEndPoint">Local IP and port (port 0 binds an ephemeral port).</param>
    /// <param name="listenerOptions">Optional socket listener configuration.</param>
    /// <returns>Running listener handle.</returns>
    public UdpServerListener StartListener(IPEndPoint bindEndPoint, UdpListenerOptions? listenerOptions = null)
    {
        using (_lifecycleLock.EnterScope())
        {
            ObjectDisposedException.ThrowIf(_shuttingDown != 0, this);
            _inFlightListenerStarts++;
        }

        UdpServerListener? listener = null;
        bool registered = false;
        TaskCompletionSource? drainToComplete = null;

        try
        {
            listener = new UdpServerListener(
                this,
                bindEndPoint,
                listenerOptions ?? new UdpListenerOptions(),
                _options,
                _sessions,
                _slabPool,
                _callbacks);
        }
        finally
        {
            using (_lifecycleLock.EnterScope())
            {
                if (listener is not null && _shuttingDown == 0)
                {
                    _listeners.Add(listener);
                    registered = true;
                }

                if (--_inFlightListenerStarts == 0 && _listenerStartsDrainedTcs is not null)
                {
                    drainToComplete = _listenerStartsDrainedTcs;
                    _listenerStartsDrainedTcs = null;
                }
            }

            if (listener is not null && !registered)
            {
                listener.StopAsync().AsTask().GetAwaiter().GetResult();
            }

            drainToComplete?.TrySetResult();
        }

        ObjectDisposedException.ThrowIf(!registered, this);
        return listener!;
    }

    /// <summary>
    /// Initiates an outbound UDP handshake to <paramref name="remoteEndPoint"/>.
    /// </summary>
    public ValueTask<UdpConnectResult> ConnectAsync(
        IPEndPoint remoteEndPoint,
        TimeSpan connectTimeout,
        CancellationToken cancellationToken = default)
    {
        if (Volatile.Read(ref _shuttingDown) != 0)
        {
            return ValueTask.FromResult(new UdpConnectResult(UdpConnectionHandle.Invalid, SocketError.OperationAborted));
        }

        return _dialer.ConnectAsync(remoteEndPoint, connectTimeout, cancellationToken);
    }

    /// <summary>
    /// Initiates an outbound UDP handshake to a hostname or IP literal (IP literals bypass DNS).
    /// </summary>
    public ValueTask<UdpConnectResult> ConnectAsync(
        string host,
        int port,
        TimeSpan connectTimeout,
        CancellationToken cancellationToken = default)
    {
        if (Volatile.Read(ref _shuttingDown) != 0)
        {
            return ValueTask.FromResult(new UdpConnectResult(UdpConnectionHandle.Invalid, SocketError.OperationAborted));
        }

        return _dialer.ConnectAsync(host, port, connectTimeout, cancellationToken);
    }

    /// <summary>
    /// Serializes a datagram payload directly into an outbound buffer via <paramref name="writer"/> and sends it non-blockingly.
    /// </summary>
    /// <typeparam name="TWriter">Writer type (supports stack-only <see langword="ref struct"/>).</typeparam>
    /// <param name="handle">Target session handle.</param>
    /// <param name="maxPayloadLength">Upper bound on bytes <paramref name="writer"/> may write.</param>
    /// <param name="writer">Serializer invoked directly against the outbound payload slice.</param>
    /// <param name="mode">Delivery mode header stamped onto the datagram.</param>
    /// <returns>Send outcome.</returns>
    public UdpSendStatus TrySend<TWriter>(
        UdpConnectionHandle handle,
        int maxPayloadLength,
        ref TWriter writer,
        UdpDeliveryMode mode = UdpDeliveryMode.UnreliableSequenced)
        where TWriter : IUdpFrameWriter, allows ref struct
    {
        if (maxPayloadLength <= 0)
        {
            return UdpSendStatus.InvalidLength;
        }

        UdpSessionSlot? slot = _sessions.GetSlot(handle);
        if (slot is null ||
            !slot.TryGetSendTarget(
                handle.Generation,
                out ulong sessionId,
                out ushort negotiatedMaxPayload,
                out Socket? socket,
                out SocketAddress? remoteAddress) ||
            socket is null ||
            remoteAddress is null)
        {
            return UdpSendStatus.Closed;
        }

        if (maxPayloadLength > negotiatedMaxPayload)
        {
            return UdpSendStatus.TooLarge;
        }

        int totalCapacity = UdpHeaderCodec.HeaderSize + maxPayloadLength;
        if (totalCapacity <= StackSendThresholdBytes)
        {
            Span<byte> stackFrame = stackalloc byte[totalCapacity];
            return WriteAndSend(slot, handle.Generation, socket, remoteAddress, sessionId, maxPayloadLength, mode, stackFrame, ref writer);
        }

        if (!_slabPool.TryRent(out DatagramSlot? jumboSlot, out uint jumboToken) || jumboSlot is null)
        {
            return UdpSendStatus.BufferFull;
        }

        try
        {
            Span<byte> jumboFrame = jumboSlot.GetSpan(0, totalCapacity);
            return WriteAndSend(slot, handle.Generation, socket, remoteAddress, sessionId, maxPayloadLength, mode, jumboFrame, ref writer);
        }
        finally
        {
            jumboSlot.Release(jumboToken);
        }
    }

    /// <summary>
    /// Sends a pre-built raw payload slice over UDP with zero intermediate copies.
    /// </summary>
    public UdpSendStatus TrySend(
        UdpConnectionHandle handle,
        ReadOnlySpan<byte> payload,
        UdpDeliveryMode mode = UdpDeliveryMode.UnreliableSequenced)
    {
        var writer = new RawSpanWriter(payload);
        return TrySend(handle, payload.Length, ref writer, mode);
    }

    /// <summary>Reads the session's user tag if the handle still matches the slot's generation.</summary>
    public bool TryGetTag(UdpConnectionHandle handle, out object? tag)
    {
        UdpSessionSlot? slot = _sessions.GetSlot(handle);
        if (slot is null)
        {
            tag = null;
            return false;
        }

        return slot.TryGetTag(handle.Generation, out tag);
    }

    /// <summary>Updates the session's user tag if the handle still matches the slot's generation.</summary>
    public bool TrySetTag(UdpConnectionHandle handle, object? tag)
    {
        UdpSessionSlot? slot = _sessions.GetSlot(handle);
        return slot is not null && slot.TrySetTag(handle.Generation, tag);
    }

    /// <summary>Returns the negotiated maximum payload bytes for an open session, or 0 if closed/invalid.</summary>
    public int GetNegotiatedMaxPayload(UdpConnectionHandle handle)
    {
        UdpSessionSlot? slot = _sessions.GetSlot(handle);
        return slot?.GetNegotiatedMaxPayload(handle.Generation) ?? 0;
    }

    /// <summary>
    /// Closes the specified session (idempotent and safe to call re-entrantly from callbacks).
    /// Sends best-effort Disconnect control datagrams to the remote peer when closed locally.
    /// </summary>
    public void Disconnect(
        UdpConnectionHandle handle,
        UdpDisconnectReason reason = UdpDisconnectReason.LocalDisconnect)
    {
        UdpSessionSlot? slot = _sessions.GetSlot(handle);
        slot?.BeginDisconnect(handle.Generation, reason, _sessions, _callbacks, SendDisconnectBestEffort);
    }

    /// <summary>
    /// Stops all listeners, disconnects active sessions, and awaits all background receive loops.
    /// Concurrent callers share and await the same shutdown completion task.
    /// </summary>
    public ValueTask ShutdownAsync()
    {
        Task core;
        using (_lifecycleLock.EnterScope())
        {
            _shutdownCoreTask ??= ShutdownCoreAsync();
            core = _shutdownCoreTask;
        }

        return new ValueTask(core);
    }

    private async Task ShutdownCoreAsync()
    {
        Task? waitForInFlightDials = null;
        Task? waitForListenerStarts = null;
        using (_lifecycleLock.EnterScope())
        {
            Volatile.Write(ref _shuttingDown, 1);
            if (_inFlightDials > 0)
            {
                _dialsDrainedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                waitForInFlightDials = _dialsDrainedTcs.Task;
            }

            if (_inFlightListenerStarts > 0)
            {
                _listenerStartsDrainedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                waitForListenerStarts = _listenerStartsDrainedTcs.Task;
            }
        }

        await _reaper.DisposeAsync().ConfigureAwait(false);
        await _shutdownCts.CancelAsync().ConfigureAwait(false);

        if (waitForListenerStarts is not null)
        {
            await waitForListenerStarts.ConfigureAwait(false);
        }

        if (waitForInFlightDials is not null)
        {
            await waitForInFlightDials.ConfigureAwait(false);
        }

        DisconnectAllActiveSlots();

        UdpServerListener[] listeners;
        using (_lifecycleLock.EnterScope())
        {
            listeners = [.. _listeners];
        }

        for (int i = 0; i < listeners.Length; i++)
        {
            await listeners[i].StopAsync().ConfigureAwait(false);
        }

        Task[] clientLoops;
        using (_lifecycleLock.EnterScope())
        {
            clientLoops = [.. _clientLoops];
            _clientLoops.Clear();
        }

        if (clientLoops.Length > 0)
        {
            await Task.WhenAll(clientLoops).ConfigureAwait(false);
        }

        DisconnectAllActiveSlots();
        _shutdownCts.Dispose();
    }

    private void DisconnectAllActiveSlots()
    {
        UdpSessionSlot[] slots = _sessions.Slots;
        for (int i = 0; i < slots.Length; i++)
        {
            if (slots[i].TrySnapshotForReaper(out UdpConnectionHandle handle, out _, out _, out _, out _, out _))
            {
                Disconnect(handle, UdpDisconnectReason.HostShutdown);
            }
        }
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync() => ShutdownAsync();

    internal void UnregisterListener(UdpServerListener listener)
    {
        using (_lifecycleLock.EnterScope())
        {
            _listeners.Remove(listener);
        }
    }

    internal bool TryEnterDial(out CancellationToken shutdownToken)
    {
        using (_lifecycleLock.EnterScope())
        {
            if (_shuttingDown != 0)
            {
                shutdownToken = default;
                return false;
            }

            _inFlightDials++;
            shutdownToken = _shutdownCts.Token;
            return true;
        }
    }

    internal void RegisterClientLoopAndExitDial(Task loopTask)
    {
        TaskCompletionSource? toComplete = null;
        using (_lifecycleLock.EnterScope())
        {
            // Prune completed client loop tasks to avoid unbounded list growth over long uptimes.
            for (int i = _clientLoops.Count - 1; i >= 0; i--)
            {
                if (_clientLoops[i].IsCompleted)
                {
                    _clientLoops.RemoveAt(i);
                }
            }

            _clientLoops.Add(loopTask);
            if (--_inFlightDials == 0)
            {
                toComplete = _dialsDrainedTcs;
                _dialsDrainedTcs = null;
            }
        }

        toComplete?.TrySetResult();
    }

    internal void ExitDialWithoutLoop()
    {
        TaskCompletionSource? toComplete = null;
        using (_lifecycleLock.EnterScope())
        {
            if (--_inFlightDials == 0)
            {
                toComplete = _dialsDrainedTcs;
                _dialsDrainedTcs = null;
            }
        }

        toComplete?.TrySetResult();
    }

    private static UdpSendStatus WriteAndSend<TWriter>(
        UdpSessionSlot slot,
        uint expectedGeneration,
        Socket socket,
        SocketAddress remoteAddress,
        ulong sessionId,
        int maxPayloadLength,
        UdpDeliveryMode mode,
        scoped Span<byte> frame,
        ref TWriter writer)
        where TWriter : IUdpFrameWriter, allows ref struct
    {
        UdpPacketType packetType = mode == UdpDeliveryMode.UnreliableSequenced
            ? UdpPacketType.DataSequenced
            : UdpPacketType.DataUnreliable;

        return slot.WriteStampAndSend(
            expectedGeneration,
            packetType,
            mode,
            sessionId,
            maxPayloadLength,
            socket,
            remoteAddress,
            frame,
            ref writer);
    }

    private static void SendDisconnectBestEffort(
        ulong sessionId,
        Socket socket,
        SocketAddress remoteAddress,
        UdpDisconnectReason reason)
    {
        Span<byte> packet = stackalloc byte[UdpHeaderCodec.DisconnectPacketSize];
        UdpHeaderCodec.WriteDisconnect(packet, sessionId, reason);
        // Send twice to improve immediate peer teardown odds over lossy UDP links.
        UdpSocketFactory.TrySendDatagram(socket, packet, remoteAddress);
        UdpSocketFactory.TrySendDatagram(socket, packet, remoteAddress);
    }

    private readonly ref struct RawSpanWriter(ReadOnlySpan<byte> payload) : IUdpFrameWriter
    {
        private readonly ReadOnlySpan<byte> _payload = payload;

        public int Write(scoped Span<byte> destination)
        {
            _payload.CopyTo(destination);
            return _payload.Length;
        }
    }
}
