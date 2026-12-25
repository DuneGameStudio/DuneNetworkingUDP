using System.Net;
using System.Net.Sockets;
using DuneNetworkingUDP.Endpoints;

namespace DuneNetworkingUDP.Tests.Integration;

public sealed class UdpLoopbackAndLifecycleTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Handshake_Echo_BothModes_And_Graceful_Teardown(bool requireCookie)
    {
        var serverCb = new EchoCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            RequireHandshakeCookie = requireCookie,
            MaxDatagramBytes = 1_200,
        }, serverCb);
        serverCb.Host = server;

        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        var clientCb = new RecordingCallbacks();
        await using var client = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxDatagramBytes = 1_200,
        }, clientCb);

        UdpConnectResult conn = await client.ConnectAsync(listener.BoundEndPoint, TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.True(conn.IsSuccess);
        Assert.Equal(SocketError.Success, conn.SocketError);
        Assert.Equal(server.MaxPayloadBytes, client.GetNegotiatedMaxPayload(conn.Handle));
        Assert.True(await clientCb.Connected.Task.WaitAsync(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken));

        byte[] seqMsg = "sequenced-hello"u8.ToArray();
        byte[] unrelMsg = "unreliable-world"u8.ToArray();
        Assert.Equal(UdpSendStatus.Sent, client.TrySend(conn.Handle, seqMsg, UdpDeliveryMode.UnreliableSequenced));
        Assert.Equal(UdpSendStatus.Sent, client.TrySend(conn.Handle, unrelMsg, UdpDeliveryMode.Unreliable));

        var gotSeq = await clientCb.WaitForFramesAsync(2, TimeSpan.FromSeconds(2));
        Assert.Contains(gotSeq, f => f.Mode == UdpDeliveryMode.UnreliableSequenced && f.Data.SequenceEqual(seqMsg));
        Assert.Contains(gotSeq, f => f.Mode == UdpDeliveryMode.Unreliable && f.Data.SequenceEqual(unrelMsg));

        client.Disconnect(conn.Handle);
        Assert.Equal(UdpDisconnectReason.LocalDisconnect, await clientCb.Disconnected.Task.WaitAsync(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken));
        Assert.Equal(UdpDisconnectReason.RemoteClosed, await serverCb.Disconnected.Task.WaitAsync(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken));

        await WaitUntilAsync(() => server.ActiveConnectionCount == 0 && client.ActiveConnectionCount == 0);
        // While listeners/client loops are parked in ReceiveFromAsync, each listener loop holds 1 active DatagramSlot.
        Assert.Equal(server.SlabPool.AllocatedCount - listener.SocketCount, server.SlabPool.FreeCount);
        await server.ShutdownAsync();
        await client.ShutdownAsync();
        Assert.Equal(server.SlabPool.AllocatedCount, server.SlabPool.FreeCount);
        Assert.Equal(client.SlabPool.AllocatedCount, client.SlabPool.FreeCount);
    }

    [Fact]
    public async Task Jumbo_Datagram_And_RefStruct_Variable_Writer_And_Error_Statuses()
    {
        var serverCb = new EchoCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxDatagramBytes = 16_000,
            PreAllocatedDatagramSlots = 16,
            MaxDatagramSlots = 64,
        }, serverCb);
        serverCb.Host = server;

        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        var clientCb = new RecordingCallbacks();
        await using var client = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxDatagramBytes = 8_000,
            PreAllocatedDatagramSlots = 16,
            MaxDatagramSlots = 64,
        }, clientCb);

        UdpConnectResult conn = await client.ConnectAsync(listener.BoundEndPoint, TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.True(conn.IsSuccess);
        // Negotiated ceiling must be min(client, server).
        Assert.Equal(client.MaxPayloadBytes, client.GetNegotiatedMaxPayload(conn.Handle));

        var badZero = new FixedReturnWriter(0);
        var badOver = new FixedReturnWriter(100);
        Assert.Equal(UdpSendStatus.InvalidLength, client.TrySend(conn.Handle, 0, ref badZero));
        Assert.Equal(UdpSendStatus.TooLarge, client.TrySend(conn.Handle, client.MaxPayloadBytes + 1, ref badOver));
        Assert.Equal(UdpSendStatus.InvalidWriterLength, client.TrySend(conn.Handle, 16, ref badZero));
        Assert.Equal(UdpSendStatus.InvalidWriterLength, client.TrySend(conn.Handle, 16, ref badOver));

        // Jumbo payload (> 2,048 B stackalloc threshold) exercises pooled DatagramSlot send path.
        byte[] jumbo = new byte[6_000];
        for (int i = 0; i < jumbo.Length; i++)
        {
            jumbo[i] = (byte)(i * 31);
        }

        Assert.Equal(UdpSendStatus.Sent, client.TrySend(conn.Handle, jumbo, UdpDeliveryMode.UnreliableSequenced));

        // Variable-length ref struct writer shrinks actual wire payload from 200 to 5 bytes.
        var shrinking = new ShrinkingRefWriter("short"u8);
        Assert.Equal(UdpSendStatus.Sent, client.TrySend(conn.Handle, 200, ref shrinking, UdpDeliveryMode.UnreliableSequenced));

        var frames = await clientCb.WaitForFramesAsync(2, TimeSpan.FromSeconds(2));
        Assert.Contains(frames, f => f.Data.Length == 6_000 && f.Data.SequenceEqual(jumbo));
        Assert.Contains(frames, f => f.Data.SequenceEqual("short"u8.ToArray()));

        client.Disconnect(conn.Handle);
        await WaitUntilAsync(() => server.ActiveConnectionCount == 0 && client.ActiveConnectionCount == 0);
        Assert.Equal(UdpSendStatus.Closed, client.TrySend(conn.Handle, "late"u8));
    }

    [Fact]
    public async Task IPv6_DualMode_And_Hostname_And_Timeout_And_Capacity()
    {
        var serverCb = new EchoCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 2,
        }, serverCb);
        serverCb.Host = server;

        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.IPv6Any, 0), new UdpListenerOptions { DualMode = true });

        var clientCb = new RecordingCallbacks();
        await using var client = new UdpNetworkHost(new UdpNetworkHostOptions { MaxConnections = 4 }, clientCb);

        UdpConnectResult c1 = await client.ConnectAsync("127.0.0.1", listener.BoundEndPoint.Port, TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
        UdpConnectResult c2 = await client.ConnectAsync("localhost", listener.BoundEndPoint.Port, TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
        Assert.True(c1.IsSuccess);
        Assert.True(c2.IsSuccess);

        // 3rd client hits server MaxConnections = 2 and times out cleanly.
        UdpConnectResult c3 = await client.ConnectAsync(new IPEndPoint(IPAddress.IPv6Loopback, listener.BoundEndPoint.Port), TimeSpan.FromMilliseconds(350), TestContext.Current.CancellationToken);
        Assert.False(c3.IsSuccess);
        Assert.True(c3.TimedOut);
        Assert.Equal(2, client.ActiveConnectionCount);

        // Cancellation path.
        using var cts = new CancellationTokenSource(100);
        UdpConnectResult c4 = await client.ConnectAsync(new IPEndPoint(IPAddress.Loopback, 1), TimeSpan.FromSeconds(10), cts.Token);
        Assert.False(c4.IsSuccess);
        Assert.Equal(SocketError.OperationAborted, c4.SocketError);
    }

    [Fact]
    public async Task Reentrant_Disconnect_From_OnConnected_And_OnFrame_Never_Deadlocks()
    {
        var onConnectClose = new DisconnectingCallbacks(disconnectOnConnect: true, disconnectOnFrame: false);
        await using var server1 = new UdpNetworkHost(new UdpNetworkHostOptions(), onConnectClose);
        onConnectClose.Host = server1;
        await using UdpServerListener l1 = server1.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        var c1Cb = new RecordingCallbacks();
        await using var c1 = new UdpNetworkHost(new UdpNetworkHostOptions(), c1Cb);
        UdpConnectResult r1 = await c1.ConnectAsync(l1.BoundEndPoint, TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
        Assert.True(r1.IsSuccess);
        Assert.Equal(UdpDisconnectReason.ProtocolError, await onConnectClose.Disconnected.Task.WaitAsync(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken));
        Assert.Equal(UdpDisconnectReason.RemoteClosed, await c1Cb.Disconnected.Task.WaitAsync(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken));

        var onFrameClose = new DisconnectingCallbacks(disconnectOnConnect: false, disconnectOnFrame: true);
        await using var server2 = new UdpNetworkHost(new UdpNetworkHostOptions(), onFrameClose);
        onFrameClose.Host = server2;
        await using UdpServerListener l2 = server2.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        var c2Cb = new RecordingCallbacks();
        await using var c2 = new UdpNetworkHost(new UdpNetworkHostOptions(), c2Cb);
        UdpConnectResult r2 = await c2.ConnectAsync(l2.BoundEndPoint, TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
        Assert.True(r2.IsSuccess);
        c2.TrySend(r2.Handle, "boom"u8);
        Assert.Equal(UdpDisconnectReason.ProtocolError, await onFrameClose.Disconnected.Task.WaitAsync(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken));
        Assert.Equal(UdpDisconnectReason.RemoteClosed, await c2Cb.Disconnected.Task.WaitAsync(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken));
        await WaitUntilAsync(() => server1.ActiveConnectionCount == 0 && server2.ActiveConnectionCount == 0);
    }

    private static async Task WaitUntilAsync(Func<bool> condition, int timeoutMs = 3_000)
    {
        long deadline = Environment.TickCount64 + timeoutMs;
        while (!condition())
        {
            if (Environment.TickCount64 - deadline >= 0)
            {
                Assert.Fail("Condition timed out.");
            }

            await Task.Delay(10);
        }
    }

    private readonly struct FixedReturnWriter(int returnValue) : IUdpFrameWriter
    {
        public int Write(scoped Span<byte> destination) => returnValue;
    }

    private readonly ref struct ShrinkingRefWriter(ReadOnlySpan<byte> data) : IUdpFrameWriter
    {
        private readonly ReadOnlySpan<byte> _data = data;

        public int Write(scoped Span<byte> destination)
        {
            _data.CopyTo(destination);
            return _data.Length;
        }
    }

    private sealed class EchoCallbacks : IUdpTransportCallbacks
    {
        public UdpNetworkHost? Host { get; set; }
        public TaskCompletionSource<UdpDisconnectReason> Disconnected { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void OnConnected(UdpConnectionContext ctx) { }

        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode)
        {
            Host?.TrySend(ctx.Handle, lease.Payload, mode);
            lease.Dispose();
        }

        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason)
        {
            Disconnected.TrySetResult(reason);
        }
    }

    private sealed class DisconnectingCallbacks(bool disconnectOnConnect, bool disconnectOnFrame) : IUdpTransportCallbacks
    {
        public UdpNetworkHost? Host { get; set; }
        public TaskCompletionSource<UdpDisconnectReason> Disconnected { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void OnConnected(UdpConnectionContext ctx)
        {
            if (disconnectOnConnect)
            {
                Host?.Disconnect(ctx.Handle, UdpDisconnectReason.ProtocolError);
            }
        }

        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode)
        {
            if (disconnectOnFrame)
            {
                Host?.Disconnect(ctx.Handle, UdpDisconnectReason.ProtocolError);
            }

            lease.Dispose();
        }

        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason)
        {
            Disconnected.TrySetResult(reason);
        }
    }

    private sealed class RecordingCallbacks : IUdpTransportCallbacks
    {
        private readonly Lock _lock = new();
        private readonly List<(UdpDeliveryMode Mode, byte[] Data)> _frames = [];

        public TaskCompletionSource<bool> Connected { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<UdpDisconnectReason> Disconnected { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void OnConnected(UdpConnectionContext ctx) => Connected.TrySetResult(true);

        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode)
        {
            using (_lock.EnterScope())
            {
                _frames.Add((mode, lease.Payload.ToArray()));
            }

            lease.Dispose();
        }

        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason) => Disconnected.TrySetResult(reason);

        public async Task<List<(UdpDeliveryMode Mode, byte[] Data)>> WaitForFramesAsync(int count, TimeSpan timeout)
        {
            long deadline = Environment.TickCount64 + (long)timeout.TotalMilliseconds;
            while (true)
            {
                using (_lock.EnterScope())
                {
                    if (_frames.Count >= count)
                    {
                        return [.. _frames];
                    }
                }

                if (Environment.TickCount64 - deadline >= 0)
                {
                    Assert.Fail($"Expected {count} frames within {timeout}.");
                }

                await Task.Delay(5);
            }
        }
    }
}
