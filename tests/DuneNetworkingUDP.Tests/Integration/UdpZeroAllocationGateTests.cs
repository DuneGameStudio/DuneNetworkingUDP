using System.Buffers.Binary;
using System.Net;

namespace DuneNetworkingUDP.Tests.Integration;

[CollectionDefinition("UdpZeroAlloc", DisableParallelization = true)]
public sealed class UdpZeroAllocSuite;

[Collection("UdpZeroAlloc")]
public sealed class UdpZeroAllocationGateTests
{
    [Fact]
    public async Task Loopback_50k_RoundTrips_Allocate_Zero_Steady_State_Bytes()
    {
        var serverCb = new EchoCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 16,
            RequireHandshakeCookie = true,
            ReaperInterval = TimeSpan.Zero,
            IdleTimeout = TimeSpan.Zero,
            HeartbeatInterval = TimeSpan.Zero,
        }, serverCb);
        serverCb.Host = server;
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        using var clientCb = new SignalEchoCallbacks();
        await using var client = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 16,
            ReaperInterval = TimeSpan.Zero,
            IdleTimeout = TimeSpan.Zero,
            HeartbeatInterval = TimeSpan.Zero,
        }, clientCb);

        UdpConnectResult conn = await client.ConnectAsync(listener.BoundEndPoint, TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.True(conn.IsSuccess);

        long threadAlloc = -1;
        long procAlloc = -1;
        var senderThread = new Thread(() =>
        {
            for (int i = 0; i < 5_000; i++)
            {
                var mode = (i & 1) == 0 ? UdpDeliveryMode.UnreliableSequenced : UdpDeliveryMode.Unreliable;
                var w = new IntPayloadWriter(i);
                if (client.TrySend(conn.Handle, 32, ref w, mode) != UdpSendStatus.Sent)
                {
                    throw new InvalidOperationException($"Warmup TrySend failed at {i}.");
                }

                clientCb.WaitNext();
            }

            long threadBefore = GC.GetAllocatedBytesForCurrentThread();
            long procBefore = GC.GetTotalAllocatedBytes(precise: true);

            const int rounds = 50_000;
            for (int i = 0; i < rounds; i++)
            {
                var mode = (i & 1) == 0 ? UdpDeliveryMode.UnreliableSequenced : UdpDeliveryMode.Unreliable;
                var w = new IntPayloadWriter(i);
                if (client.TrySend(conn.Handle, 32, ref w, mode) != UdpSendStatus.Sent)
                {
                    throw new InvalidOperationException($"TrySend failed at round {i}.");
                }

                clientCb.WaitNext();
            }

            threadAlloc = GC.GetAllocatedBytesForCurrentThread() - threadBefore;
            procAlloc = GC.GetTotalAllocatedBytes(precise: true) - procBefore;
        });
        senderThread.Start();
        Assert.True(senderThread.Join(TimeSpan.FromSeconds(30)));

        TestContext.Current.TestOutputHelper?.WriteLine(
            $"50k UDP round-trips: threadAlloc={threadAlloc} B, processTotalAlloc={procAlloc} B");

        Assert.Equal(0L, threadAlloc);
        // Process-wide budget stays negligible (< 4 KiB across 50,000 full async loopback round-trips).
        Assert.True(procAlloc < 4_096, $"Unexpected process allocation across 50k UDP round-trips: {procAlloc} B");

        client.Disconnect(conn.Handle);
        long deadline = Environment.TickCount64 + 3_000;
        while (server.ActiveConnectionCount != 0 || client.ActiveConnectionCount != 0)
        {
            if (Environment.TickCount64 - deadline >= 0)
            {
                Assert.Fail("Sessions failed to clean up.");
            }

            await Task.Delay(10, TestContext.Current.CancellationToken);
        }

        await server.ShutdownAsync();
        await client.ShutdownAsync();
        Assert.Equal(server.SlabPool.AllocatedCount, server.SlabPool.FreeCount);
        Assert.Equal(client.SlabPool.AllocatedCount, client.SlabPool.FreeCount);
    }

    [Fact]
    public async Task Stress_1000_Concurrent_Clients_Bidirectional_Traffic_And_Clean_Shutdown()
    {
        const int clientCount = 1_000;
        var serverCb = new EchoCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 2_048,
            RequireHandshakeCookie = true,
            ReaperInterval = TimeSpan.FromMilliseconds(250),
            IdleTimeout = TimeSpan.FromSeconds(15),
            HeartbeatInterval = TimeSpan.FromSeconds(5),
        }, serverCb);
        serverCb.Host = server;

        await using UdpServerListener listener = server.StartListener(
            new IPEndPoint(IPAddress.Loopback, 0),
            new UdpListenerOptions { ReusePortSockets = 4 });

        var clientCb = new StressClientCallbacks();
        await using var clients = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 2_048,
            ReaperInterval = TimeSpan.FromMilliseconds(250),
            IdleTimeout = TimeSpan.FromSeconds(15),
            HeartbeatInterval = TimeSpan.FromSeconds(5),
        }, clientCb);

        UdpConnectResult[] connected = await Task.WhenAll(
            Enumerable.Range(0, clientCount).Select(_ =>
                clients.ConnectAsync(listener.BoundEndPoint, TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken).AsTask()));

        Assert.All(connected, r => Assert.True(r.IsSuccess));
        Assert.Equal(clientCount, clients.ActiveConnectionCount);

        for (int round = 0; round < 5; round++)
        {
            foreach (UdpConnectResult r in connected)
            {
                var w = new IntPayloadWriter(round);
                clients.TrySend(r.Handle, 32, ref w, (round & 1) == 0 ? UdpDeliveryMode.UnreliableSequenced : UdpDeliveryMode.Unreliable);
            }
        }

        // Wait for echoes (loopback delivers nearly 100%, allow generous wait).
        long echoDeadline = Environment.TickCount64 + 5_000;
        while (Volatile.Read(ref clientCb.FramesReceived) < clientCount * 5 && Environment.TickCount64 - echoDeadline < 0)
        {
            await Task.Delay(20, TestContext.Current.CancellationToken);
        }

        TestContext.Current.TestOutputHelper?.WriteLine(
            $"1,000-client stress: received {clientCb.FramesReceived}/{clientCount * 5} echoes, serverActive={server.ActiveConnectionCount}");
        Assert.True(clientCb.FramesReceived >= clientCount * 4, $"Too few echoes received: {clientCb.FramesReceived}");

        // Randomly disconnect half the clients, then shut down both hosts cleanly.
        for (int i = 0; i < connected.Length; i += 2)
        {
            clients.Disconnect(connected[i].Handle);
        }

        await Task.Delay(200, TestContext.Current.CancellationToken);
        await clients.ShutdownAsync();
        await server.ShutdownAsync();

        Assert.Equal(0, server.ActiveConnectionCount);
        Assert.Equal(0, clients.ActiveConnectionCount);
        Assert.Equal(server.SlabPool.AllocatedCount, server.SlabPool.FreeCount);
        Assert.Equal(clients.SlabPool.AllocatedCount, clients.SlabPool.FreeCount);
    }

    private readonly ref struct IntPayloadWriter(int value) : IUdpFrameWriter
    {
        private readonly int _value = value;

        public int Write(scoped Span<byte> destination)
        {
            BinaryPrimitives.WriteInt32LittleEndian(destination, _value);
            return 32;
        }
    }

    private sealed class EchoCallbacks : IUdpTransportCallbacks
    {
        public UdpNetworkHost? Host { get; set; }
        public void OnConnected(UdpConnectionContext ctx) { }
        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode)
        {
            Host?.TrySend(ctx.Handle, lease.Payload, mode);
            lease.Dispose();
        }
        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason) { }
    }

    private sealed class SignalEchoCallbacks : IUdpTransportCallbacks, IDisposable
    {
        private readonly AutoResetEvent _signal = new(false);

        public void OnConnected(UdpConnectionContext ctx) { }

        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode)
        {
            lease.Dispose();
            _signal.Set();
        }

        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason) { }

        public void WaitNext() => _signal.WaitOne();

        public void Dispose() => _signal.Dispose();
    }

    private sealed class StressClientCallbacks : IUdpTransportCallbacks
    {
        public int FramesReceived;
        public void OnConnected(UdpConnectionContext ctx) { }
        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode)
        {
            Interlocked.Increment(ref FramesReceived);
            lease.Dispose();
        }
        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason) { }
    }
}
