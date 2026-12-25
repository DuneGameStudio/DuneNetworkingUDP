using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using DuneNetworkingUDP.Protocol;

namespace DuneNetworkingUDP.Tests.Integration;

public sealed class UdpReviewRegressionTests
{
    [Fact]
    public async Task ConnectAsync_ZeroDelay_ShutdownAsync_Hammer_NeverThrowsOrLeaks()
    {
        using var blackhole = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        blackhole.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        var target = (IPEndPoint)blackhole.LocalEndPoint!;

        for (int i = 0; i < 100; i++)
        {
            var host = new UdpNetworkHost(new UdpNetworkHostOptions
            {
                MaxConnections = 4,
                MaxDatagramSlots = 32,
                PreAllocatedDatagramSlots = 8,
                HandshakeRetryInterval = TimeSpan.FromMilliseconds(20),
                ReaperInterval = TimeSpan.Zero,
            }, new NullCallbacks());

            Task<UdpConnectResult> dialIp = host.ConnectAsync(target, TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken).AsTask();
            Task<UdpConnectResult> dialDns = host.ConnectAsync("localhost", target.Port, TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken).AsTask();
            Task shutdown = host.ShutdownAsync().AsTask();

            await Task.WhenAll(dialIp, dialDns, shutdown);

            Assert.False((await dialIp).IsSuccess);
            Assert.False((await dialDns).IsSuccess);
            Assert.Equal(0, host.ActiveConnectionCount);
            Assert.Equal(host.SlabPool.AllocatedCount, host.SlabPool.FreeCount);
        }
    }

    [Fact]
    public async Task Canceling_And_Disposing_ConnectToken_After_Connect_Keeps_Session_Alive()
    {
        var serverCb = new EchoCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 8,
            RequireHandshakeCookie = false,
        }, serverCb);
        serverCb.Host = server;
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        var clientCb = new CountingCallbacks();
        await using var client = new UdpNetworkHost(new UdpNetworkHostOptions { MaxConnections = 8 }, clientCb);

        UdpConnectResult conn;
        using (var connectCts = new CancellationTokenSource(TimeSpan.FromSeconds(3)))
        {
            conn = await client.ConnectAsync(listener.BoundEndPoint, TimeSpan.FromSeconds(3), connectCts.Token);
            Assert.True(conn.IsSuccess);
            await connectCts.CancelAsync();
        } // connectCts is both cancelled AND disposed right after ConnectAsync completes!

        await Task.Delay(30, TestContext.Current.CancellationToken);
        Assert.Equal(0, Volatile.Read(ref clientCb.Disconnected));

        for (int i = 0; i < 50; i++)
        {
            Assert.Equal(UdpSendStatus.Sent, client.TrySend(conn.Handle, [(byte)i, 0xAB, 0xCD]));
        }

        await WaitUntilAsync(() => Volatile.Read(ref clientCb.Frames) == 50);
        Assert.Equal(0, Volatile.Read(ref clientCb.Disconnected));
    }

    [Fact]
    public async Task Oversized_Inbound_Payload_Exceeding_NegotiatedMaxPayload_Is_Dropped()
    {
        var serverCb = new CountingCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 8,
            MaxDatagramBytes = 1_200,
            RequireHandshakeCookie = false,
            AllowAddressMigration = false,
        }, serverCb);
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        using var raw = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        raw.ReceiveTimeout = 2_000;
        raw.Bind(new IPEndPoint(IPAddress.Loopback, 0));

        // Negotiate small client max payload = 187 bytes (server allows 1,187).
        const ushort SmallMaxPayload = 187;
        byte[] hello = new byte[UdpHeaderCodec.MinHelloSize];
        UdpHeaderCodec.WriteHello(hello, 0xABCD_1234UL, SmallMaxPayload);
        raw.SendTo(hello, listener.BoundEndPoint);

        byte[] acc = new byte[64];
        EndPoint from = new IPEndPoint(IPAddress.Any, 0);
        int accLen = raw.ReceiveFrom(acc, ref from);
        Assert.True(UdpHeaderCodec.TryReadHeader(acc.AsSpan(0, accLen), out UdpPacketType type, out ulong sessionId, out _));
        Assert.Equal(UdpPacketType.Accept, type);

        // Send 500-byte payload (> 187 negotiated, <= 1,187 server MaxDatagramBytes) -> MUST be rejected!
        byte[] oversized = new byte[UdpHeaderCodec.HeaderSize + 500];
        UdpHeaderCodec.WriteHeader(oversized, UdpPacketType.DataSequenced, sessionId, seq: 1);
        raw.SendTo(oversized, listener.BoundEndPoint);

        // Send exact 187-byte payload with seq: 1 (if oversized had mutated replay window, seq: 1 would also be dropped!)
        byte[] valid = new byte[UdpHeaderCodec.HeaderSize + SmallMaxPayload];
        UdpHeaderCodec.WriteHeader(valid, UdpPacketType.DataSequenced, sessionId, seq: 1);
        raw.SendTo(valid, listener.BoundEndPoint);

        await WaitUntilAsync(() => Volatile.Read(ref serverCb.Frames) == 1);
        Assert.Equal(SmallMaxPayload, Volatile.Read(ref serverCb.LastFrameLength));
    }

    [Fact]
    public async Task StaleData_And_BogusHeartbeat_DoNotMigrateAddress_And_SpoofedDisconnect_IsIgnored()
    {
        var serverCb = new EchoCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 8,
            RequireHandshakeCookie = false,
            AllowAddressMigration = true,
        }, serverCb);
        serverCb.Host = server;
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        using var realClient = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        using var attacker = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        realClient.ReceiveTimeout = 1_000;
        attacker.ReceiveTimeout = 150;
        realClient.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        attacker.Bind(new IPEndPoint(IPAddress.Loopback, 0));

        byte[] hello = new byte[UdpHeaderCodec.MinHelloSize];
        UdpHeaderCodec.WriteHello(hello, 0x5566_7788UL, 1_000);
        realClient.SendTo(hello, listener.BoundEndPoint);

        byte[] buf = new byte[128];
        EndPoint from = new IPEndPoint(IPAddress.Any, 0);
        int accLen = realClient.ReceiveFrom(buf, ref from);
        Assert.True(UdpHeaderCodec.TryReadHeader(buf.AsSpan(0, accLen), out _, out ulong sessionId, out _));

        // Establish seq = 10 from realClient.
        byte[] d10 = new byte[UdpHeaderCodec.HeaderSize + 4];
        UdpHeaderCodec.WriteHeader(d10, UdpPacketType.DataSequenced, sessionId, seq: 10);
        d10[UdpHeaderCodec.HeaderSize] = 0x10;
        realClient.SendTo(d10, listener.BoundEndPoint);
        Assert.Equal(d10.Length, realClient.ReceiveFrom(buf, ref from));

        // 1. Attacker sends stale seq = 5 -> MUST NOT migrate address!
        byte[] stale = new byte[UdpHeaderCodec.HeaderSize + 4];
        UdpHeaderCodec.WriteHeader(stale, UdpPacketType.DataSequenced, sessionId, seq: 5);
        attacker.SendTo(stale, listener.BoundEndPoint);

        // 2. Attacker sends bogus Heartbeat seq = 99 -> MUST NOT migrate address or receive Pong!
        byte[] bogusHb = new byte[UdpHeaderCodec.HeartbeatPacketSize];
        UdpHeaderCodec.WriteHeader(bogusHb, UdpPacketType.Heartbeat, sessionId, seq: 99);
        attacker.SendTo(bogusHb, listener.BoundEndPoint);
        Assert.Throws<SocketException>(() => attacker.ReceiveFrom(buf, ref from));

        // 3. Attacker sends spoofed Disconnect (0x08) even with AllowAddressMigration = true -> MUST be ignored!
        byte[] spoofDisc = new byte[UdpHeaderCodec.DisconnectPacketSize];
        UdpHeaderCodec.WriteDisconnect(spoofDisc, sessionId, UdpDisconnectReason.RemoteClosed);
        attacker.SendTo(spoofDisc, listener.BoundEndPoint);

        await Task.Delay(50, TestContext.Current.CancellationToken);
        Assert.Equal(1, server.ActiveConnectionCount);

        // 4. Server sending on session still reaches realClient (confirming address never migrated to attacker).
        byte[] d11 = new byte[UdpHeaderCodec.HeaderSize + 4];
        UdpHeaderCodec.WriteHeader(d11, UdpPacketType.DataSequenced, sessionId, seq: 11);
        d11[UdpHeaderCodec.HeaderSize] = 0x11;
        realClient.SendTo(d11, listener.BoundEndPoint);
        int echoLen = realClient.ReceiveFrom(buf, ref from);
        Assert.Equal(d11.Length, echoLen);
        Assert.Equal(0x11, buf[UdpHeaderCodec.HeaderSize]);
    }

    [Fact]
    public async Task ConnectAsync_Localhost_FallsBack_Across_ResolvedAddresses_To_IPv4OnlyServer()
    {
        var serverCb = new EchoCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 8,
            RequireHandshakeCookie = false,
            HandshakeRetryInterval = TimeSpan.FromMilliseconds(30),
        }, serverCb);
        serverCb.Host = server;
        // IPv4-only listener (even if "localhost" resolves ::1 first on Linux, dialer must fall back to 127.0.0.1!).
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        var clientCb = new CountingCallbacks();
        await using var client = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 8,
            HandshakeRetryInterval = TimeSpan.FromMilliseconds(30),
        }, clientCb);

        UdpConnectResult res = await client.ConnectAsync("localhost", listener.BoundEndPoint.Port, TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken);
        Assert.True(res.IsSuccess, $"Expected localhost fallback to succeed, got {res.SocketError} (TimedOut={res.TimedOut})");

        Assert.Equal(UdpSendStatus.Sent, client.TrySend(res.Handle, "fallback"u8));
        await WaitUntilAsync(() => Volatile.Read(ref clientCb.Frames) == 1);
    }

    [Fact]
    public async Task Duplicate_CookieChallenge_DoesNot_Trigger_Extra_HelloWithCookie_Burst()
    {
        using var mockServer = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        mockServer.ReceiveTimeout = 2_000;
        mockServer.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        var serverEp = (IPEndPoint)mockServer.LocalEndPoint!;

        await using var client = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 2,
            HandshakeRetryInterval = TimeSpan.FromMilliseconds(400),
        }, new NullCallbacks());

        Task<UdpConnectResult> connectTask = client.ConnectAsync(serverEp, TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken).AsTask();

        byte[] buf = new byte[256];
        EndPoint clientEp = new IPEndPoint(IPAddress.Any, 0);
        int helloLen = mockServer.ReceiveFrom(buf, ref clientEp);
        Assert.True(UdpHeaderCodec.TryReadHello(buf.AsSpan(0, helloLen), out ulong nonce, out ushort maxPay));

        // Send 5 duplicate CookieChallenges back-to-back.
        byte[] challenge = new byte[UdpHeaderCodec.CookiePacketSize];
        Span<byte> tag = stackalloc byte[16];
        tag.Fill(0x42);
        UdpHeaderCodec.WriteCookiePacket(challenge, UdpPacketType.CookieChallenge, nonce, 1U, maxPay, tag);
        for (int i = 0; i < 5; i++)
        {
            mockServer.SendTo(challenge, clientEp);
        }

        // First HelloWithCookie must arrive promptly.
        int hwcLen = mockServer.ReceiveFrom(buf, ref clientEp);
        Assert.Equal(UdpHeaderCodec.CookiePacketSize, hwcLen);
        Assert.Equal((byte)UdpPacketType.HelloWithCookie, buf[0]);

        // No immediate duplicate burst should arrive during the 400ms retry interval.
        mockServer.ReceiveTimeout = 150;
        Assert.Throws<SocketException>(() => mockServer.ReceiveFrom(buf, ref clientEp));

        // Complete handshake cleanly.
        byte[] accept = new byte[UdpHeaderCodec.AcceptPacketSize];
        UdpHeaderCodec.WriteAccept(accept, 0x9999UL, nonce, maxPay);
        mockServer.SendTo(accept, clientEp);

        UdpConnectResult res = await connectTask;
        Assert.True(res.IsSuccess);
    }

    [Fact]
    public async Task StartListener_Racing_ShutdownAsync_And_ConcurrentShutdown_NeverDeadlock()
    {
        var ct = TestContext.Current.CancellationToken;
        for (int iter = 0; iter < 40; iter++)
        {
            var host = new UdpNetworkHost(new UdpNetworkHostOptions
            {
                MaxConnections = 4,
                MaxDatagramSlots = 32,
                PreAllocatedDatagramSlots = 8,
                ReaperInterval = TimeSpan.Zero,
            }, new NullCallbacks());

            Task startTask = Task.Run(() =>
            {
                try
                {
                    UdpServerListener l = host.StartListener(new IPEndPoint(IPAddress.Loopback, 0));
                    _ = l.BoundEndPoint;
                }
                catch (ObjectDisposedException)
                {
                }
            }, CancellationToken.None);

            Task s1 = host.ShutdownAsync().AsTask();
            Task s2 = host.ShutdownAsync().AsTask();
            await Task.WhenAll(startTask, s1, s2).WaitAsync(TimeSpan.FromSeconds(5), ct);
            Assert.Equal(0, host.ActiveConnectionCount);
        }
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

            await Task.Delay(5);
        }
    }

    private sealed class NullCallbacks : IUdpTransportCallbacks
    {
        public void OnConnected(UdpConnectionContext ctx) { }
        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode) => lease.Dispose();
        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason) { }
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

    private sealed class CountingCallbacks : IUdpTransportCallbacks
    {
        public int Frames;
        public int LastFrameLength;
        public int Disconnected;

        public void OnConnected(UdpConnectionContext ctx) { }
        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode)
        {
            Volatile.Write(ref LastFrameLength, lease.Length);
            Interlocked.Increment(ref Frames);
            lease.Dispose();
        }
        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason) =>
            Interlocked.Increment(ref Disconnected);
    }
}
