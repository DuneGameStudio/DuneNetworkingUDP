using System.Net;

namespace DuneNetworkingUDP.Tests.Integration;

public sealed class UdpReusePortTests
{
    [Fact]
    public async Task ReusePort_MultiSocket_Listener_Serves_100_Concurrent_Clients()
    {
        var serverCb = new EchoCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 256,
            RequireHandshakeCookie = true,
        }, serverCb);
        serverCb.Host = server;

        await using UdpServerListener listener = server.StartListener(
            new IPEndPoint(IPAddress.Loopback, 0),
            new UdpListenerOptions { ReusePortSockets = 4 });

        int expectedSockets = OperatingSystem.IsLinux() ? 4 : 1;
        Assert.Equal(expectedSockets, listener.SocketCount);

        var clientCb = new CountingCallbacks(100 * 10);
        await using var clientHost = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 256,
        }, clientCb);

        UdpConnectResult[] results = await Task.WhenAll(
            Enumerable.Range(0, 100).Select(_ =>
                clientHost.ConnectAsync(listener.BoundEndPoint, TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken).AsTask()));

        Assert.All(results, r => Assert.True(r.IsSuccess));

        for (int round = 0; round < 10; round++)
        {
            foreach (UdpConnectResult r in results)
            {
                UdpDeliveryMode mode = (round & 1) == 0 ? UdpDeliveryMode.UnreliableSequenced : UdpDeliveryMode.Unreliable;
                Assert.Equal(UdpSendStatus.Sent, clientHost.TrySend(r.Handle, [(byte)round, 1, 2, 3, 4, 5, 6, 7], mode));
            }
        }

        Assert.True(await clientCb.AllReceived.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken));

        foreach (UdpConnectResult r in results)
        {
            clientHost.Disconnect(r.Handle);
        }

        long deadline = Environment.TickCount64 + 5_000;
        while (server.ActiveConnectionCount != 0 || clientHost.ActiveConnectionCount != 0)
        {
            if (Environment.TickCount64 - deadline >= 0)
            {
                Assert.Fail($"Leaked sessions: server={server.ActiveConnectionCount}, client={clientHost.ActiveConnectionCount}");
            }

            await Task.Delay(10, TestContext.Current.CancellationToken);
        }

        Assert.Equal(server.SlabPool.AllocatedCount - listener.SocketCount, server.SlabPool.FreeCount);
        await server.ShutdownAsync();
        await clientHost.ShutdownAsync();
        Assert.Equal(server.SlabPool.AllocatedCount, server.SlabPool.FreeCount);
        Assert.Equal(clientHost.SlabPool.AllocatedCount, clientHost.SlabPool.FreeCount);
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

    private sealed class CountingCallbacks(int target) : IUdpTransportCallbacks
    {
        private int _received;
        public TaskCompletionSource<bool> AllReceived { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void OnConnected(UdpConnectionContext ctx) { }
        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode)
        {
            if (Interlocked.Increment(ref _received) >= target)
            {
                AllReceived.TrySetResult(true);
            }

            lease.Dispose();
        }
        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason) { }
    }
}
