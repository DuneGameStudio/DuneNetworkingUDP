using System.Net;

namespace DuneNetworkingUDP.Tests.Integration;

public sealed class UdpReaperAndHeartbeatTests
{
    [Fact]
    public async Task Silent_Peer_Is_Reaped_With_IdleTimeout()
    {
        var serverCb = new DisconnectTracker();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            ReaperInterval = TimeSpan.FromMilliseconds(50),
            IdleTimeout = TimeSpan.FromMilliseconds(250),
            HeartbeatInterval = TimeSpan.Zero,
        }, serverCb);
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        var clientCb = new DisconnectTracker();
        await using var client = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            ReaperInterval = TimeSpan.Zero,
            IdleTimeout = TimeSpan.Zero,
            HeartbeatInterval = TimeSpan.Zero,
        }, clientCb);

        UdpConnectResult conn = await client.ConnectAsync(listener.BoundEndPoint, TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
        Assert.True(conn.IsSuccess);

        UdpDisconnectReason serverReason = await serverCb.Disconnected.Task.WaitAsync(TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
        Assert.Equal(UdpDisconnectReason.IdleTimeout, serverReason);
        Assert.Equal(0, server.ActiveConnectionCount);
    }

    [Fact]
    public async Task Automatic_Heartbeat_PingPong_Keeps_Idle_Session_Alive_Beyond_IdleTimeout()
    {
        var serverCb = new DisconnectTracker();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            ReaperInterval = TimeSpan.FromMilliseconds(40),
            IdleTimeout = TimeSpan.FromMilliseconds(400),
            HeartbeatInterval = TimeSpan.FromMilliseconds(100),
        }, serverCb);
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        var clientCb = new DisconnectTracker();
        await using var client = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            ReaperInterval = TimeSpan.FromMilliseconds(40),
            IdleTimeout = TimeSpan.FromMilliseconds(400),
            HeartbeatInterval = TimeSpan.Zero, // Client relies solely on replying Pong to server's Ping!
        }, clientCb);

        UdpConnectResult conn = await client.ConnectAsync(listener.BoundEndPoint, TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
        Assert.True(conn.IsSuccess);

        await Task.Delay(1_200, TestContext.Current.CancellationToken);
        Assert.False(serverCb.Disconnected.Task.IsCompleted);
        Assert.False(clientCb.Disconnected.Task.IsCompleted);
        Assert.Equal(1, server.ActiveConnectionCount);
        Assert.Equal(UdpSendStatus.Sent, client.TrySend(conn.Handle, "still-alive"u8));

        client.Disconnect(conn.Handle);
        Assert.Equal(UdpDisconnectReason.RemoteClosed, await serverCb.Disconnected.Task.WaitAsync(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken));
    }

    private sealed class DisconnectTracker : IUdpTransportCallbacks
    {
        public TaskCompletionSource<UdpDisconnectReason> Disconnected { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public void OnConnected(UdpConnectionContext ctx) { }
        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode) => lease.Dispose();
        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason) => Disconnected.TrySetResult(reason);
    }
}
