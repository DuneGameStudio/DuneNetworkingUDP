using System.Net;
using System.Net.Sockets;
using DuneNetworkingUDP.Protocol;

namespace DuneNetworkingUDP.Tests.Integration;

public sealed class UdpHandshakeAndMigrationTests
{
    [Fact]
    public async Task AntiAmplification_Spoof_Flood_Allocates_Zero_Sessions()
    {
        var cb = new SimpleCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            RequireHandshakeCookie = true,
            MaxConnections = 64,
        }, cb);
        cb.Host = server;
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        using var raw = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        raw.ReceiveTimeout = 200;
        raw.Bind(new IPEndPoint(IPAddress.Loopback, 0));

        byte[] undersized = new byte[127];
        UdpHeaderCodec.WriteHeader(undersized, UdpPacketType.Hello, 0, 0);
        undersized[UdpHeaderCodec.HeaderSize + 8] = UdpHeaderCodec.ProtocolVersion;
        undersized[UdpHeaderCodec.HeaderSize + 9] = 100;

        byte[] wrongVersion = new byte[UdpHeaderCodec.MinHelloSize];
        UdpHeaderCodec.WriteHello(wrongVersion, 123UL, 1_000);
        wrongVersion[UdpHeaderCodec.HeaderSize + 8] = 0x99;

        byte[] forgedCookie = new byte[UdpHeaderCodec.CookiePacketSize];
        Span<byte> fakeTag = stackalloc byte[16];
        fakeTag.Fill(0xAB);
        UdpHeaderCodec.WriteCookiePacket(forgedCookie, UdpPacketType.HelloWithCookie, 123UL, 1U, 1_000, fakeTag);

        for (int i = 0; i < 1_000; i++)
        {
            raw.SendTo(undersized, listener.BoundEndPoint);
            raw.SendTo(wrongVersion, listener.BoundEndPoint);
            raw.SendTo(forgedCookie, listener.BoundEndPoint);
        }

        // Valid Hello (128 B) must return strictly 43 B CookieChallenge (< 0.34x amplification).
        byte[] validHello = new byte[UdpHeaderCodec.MinHelloSize];
        UdpHeaderCodec.WriteHello(validHello, 0xCAFEUL, 1_187);
        raw.SendTo(validHello, listener.BoundEndPoint);

        byte[] recv = new byte[256];
        EndPoint from = new IPEndPoint(IPAddress.Any, 0);
        int n = raw.ReceiveFrom(recv, ref from);
        Assert.Equal(UdpHeaderCodec.CookiePacketSize, n);
        Assert.Equal(UdpPacketType.CookieChallenge, (UdpPacketType)recv[0]);
        Assert.Equal(0, server.ActiveConnectionCount);
    }

    [Fact]
    public async Task Retried_HelloWithCookie_Deduplicates_To_Same_SessionId()
    {
        var cb = new SimpleCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            RequireHandshakeCookie = true,
            MaxConnections = 64,
        }, cb);
        cb.Host = server;
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        using var raw = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        raw.ReceiveTimeout = 1_000;
        raw.Bind(new IPEndPoint(IPAddress.Loopback, 0));

        byte[] hello = new byte[UdpHeaderCodec.MinHelloSize];
        UdpHeaderCodec.WriteHello(hello, 0x7777UL, 1_000);
        raw.SendTo(hello, listener.BoundEndPoint);

        byte[] recv = new byte[256];
        EndPoint from = new IPEndPoint(IPAddress.Any, 0);
        int n = raw.ReceiveFrom(recv, ref from);
        Assert.Equal(UdpHeaderCodec.CookiePacketSize, n);

        // Echo exact cookie payload 5 times as HelloWithCookie.
        recv[0] = (byte)UdpPacketType.HelloWithCookie;
        ulong firstSessionId = 0;
        for (int i = 0; i < 5; i++)
        {
            raw.SendTo(recv, 0, UdpHeaderCodec.CookiePacketSize, SocketFlags.None, listener.BoundEndPoint);
            byte[] accBuf = new byte[64];
            int accLen = raw.ReceiveFrom(accBuf, ref from);
            Assert.Equal(UdpHeaderCodec.AcceptPacketSize, accLen);
            Assert.True(UdpHeaderCodec.TryReadHeader(accBuf.AsSpan(0, accLen), out UdpPacketType t, out ulong sid, out _));
            Assert.Equal(UdpPacketType.Accept, t);
            if (i == 0)
            {
                firstSessionId = sid;
            }
            else
            {
                Assert.Equal(firstSessionId, sid);
            }
        }

        Assert.Equal(1, server.ActiveConnectionCount);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Peer_Address_Migration_Follows_When_Enabled_And_Blocks_When_Disabled(bool allowMigration)
    {
        var cb = new SimpleCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            RequireHandshakeCookie = false,
            AllowAddressMigration = allowMigration,
        }, cb);
        cb.Host = server;
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        using var sockA = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        using var sockB = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        sockA.ReceiveTimeout = 500;
        sockB.ReceiveTimeout = 300;
        sockA.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        sockB.Bind(new IPEndPoint(IPAddress.Loopback, 0));

        byte[] hello = new byte[UdpHeaderCodec.MinHelloSize];
        UdpHeaderCodec.WriteHello(hello, 555UL, 1_000);
        sockA.SendTo(hello, listener.BoundEndPoint);

        byte[] acc = new byte[64];
        EndPoint from = new IPEndPoint(IPAddress.Any, 0);
        int accLen = sockA.ReceiveFrom(acc, ref from);
        Assert.Equal(UdpHeaderCodec.AcceptPacketSize, accLen);
        Assert.True(UdpHeaderCodec.TryReadHeader(acc.AsSpan(0, accLen), out _, out ulong sessionId, out _));

        // Send frame #1 from Socket A.
        byte[] pkt1 = new byte[UdpHeaderCodec.HeaderSize + 4];
        UdpHeaderCodec.WriteHeader(pkt1, UdpPacketType.DataSequenced, sessionId, 1);
        "one!"u8.CopyTo(pkt1.AsSpan(UdpHeaderCodec.HeaderSize));
        sockA.SendTo(pkt1, listener.BoundEndPoint);

        byte[] echo = new byte[64];
        int e1 = sockA.ReceiveFrom(echo, ref from);
        Assert.Equal(UdpHeaderCodec.HeaderSize + 4, e1);

        // Send frame #2 with same SessionId from Socket B (simulating Wi-Fi -> cellular port change).
        byte[] pkt2 = new byte[UdpHeaderCodec.HeaderSize + 4];
        UdpHeaderCodec.WriteHeader(pkt2, UdpPacketType.DataSequenced, sessionId, 2);
        "two!"u8.CopyTo(pkt2.AsSpan(UdpHeaderCodec.HeaderSize));
        sockB.SendTo(pkt2, listener.BoundEndPoint);

        if (allowMigration)
        {
            int e2 = sockB.ReceiveFrom(echo, ref from);
            Assert.Equal(UdpHeaderCodec.HeaderSize + 4, e2);
            Assert.Equal("two!"u8.ToArray(), echo.AsSpan(UdpHeaderCodec.HeaderSize, 4).ToArray());
        }
        else
        {
            Assert.Throws<SocketException>(() => sockB.ReceiveFrom(echo, ref from));
            // Socket A remains healthy and unaffected.
            byte[] pkt3 = new byte[UdpHeaderCodec.HeaderSize + 4];
            UdpHeaderCodec.WriteHeader(pkt3, UdpPacketType.DataSequenced, sessionId, 3);
            "tri!"u8.CopyTo(pkt3.AsSpan(UdpHeaderCodec.HeaderSize));
            sockA.SendTo(pkt3, listener.BoundEndPoint);
            int e3 = sockA.ReceiveFrom(echo, ref from);
            Assert.Equal("tri!"u8.ToArray(), echo.AsSpan(UdpHeaderCodec.HeaderSize, 4).ToArray());
        }
    }

    [Fact]
    public async Task Pool_Exhaustion_Drops_Data_Cleanly_And_Recovers_After_Leases_Disposed()
    {
        var serverCb = new HoldingCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            RequireHandshakeCookie = false,
            MaxDatagramBytes = 256,
            MaxDatagramSlots = 16,
            PreAllocatedDatagramSlots = 16,
        }, serverCb);
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        var clientCb = new SimpleCallbacks();
        await using var client = new UdpNetworkHost(new UdpNetworkHostOptions { MaxDatagramBytes = 256 }, clientCb);
        UdpConnectResult conn = await client.ConnectAsync(listener.BoundEndPoint, TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
        Assert.True(conn.IsSuccess);

        // Flood more frames than pool capacity while server holds all leases without disposing.
        for (int i = 0; i < 40; i++)
        {
            client.TrySend(conn.Handle, [(byte)i, 0xCC, 0xDD, 0xEE], UdpDeliveryMode.Unreliable);
        }

        await Task.Delay(150, TestContext.Current.CancellationToken);
        Assert.True(serverCb.HeldCount > 0 && serverCb.HeldCount <= 16);

        // Release all held leases, mutate in-place first to prove cross-thread lease safety.
        serverCb.MutateAndDisposeAll();
        await Task.Delay(50, TestContext.Current.CancellationToken);

        int before = serverCb.TotalReceived;
        client.TrySend(conn.Handle, "after-recover"u8, UdpDeliveryMode.Unreliable);
        long deadline = Environment.TickCount64 + 2_000;
        while (serverCb.TotalReceived == before && Environment.TickCount64 - deadline < 0)
        {
            await Task.Delay(10, TestContext.Current.CancellationToken);
        }

        Assert.True(serverCb.TotalReceived > before);
        serverCb.MutateAndDisposeAll();

        client.Disconnect(conn.Handle);
        await Task.Delay(100, TestContext.Current.CancellationToken);
        await server.ShutdownAsync();
        await client.ShutdownAsync();
        Assert.Equal(server.SlabPool.AllocatedCount, server.SlabPool.FreeCount);
    }

    private sealed class SimpleCallbacks : IUdpTransportCallbacks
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

    private sealed class HoldingCallbacks : IUdpTransportCallbacks
    {
        private readonly Lock _lock = new();
        private readonly List<UdpFrameLease> _held = [];
        public int TotalReceived;

        public int HeldCount
        {
            get { using (_lock.EnterScope()) return _held.Count; }
        }

        public void OnConnected(UdpConnectionContext ctx) { }

        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode)
        {
            Interlocked.Increment(ref TotalReceived);
            using (_lock.EnterScope())
            {
                _held.Add(lease);
            }
        }

        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason) { }

        public void MutateAndDisposeAll()
        {
            List<UdpFrameLease> copy;
            using (_lock.EnterScope())
            {
                copy = [.. _held];
                _held.Clear();
            }

            foreach (UdpFrameLease lease in copy)
            {
                UdpFrameLease l = lease;
                Span<byte> payload = l.Payload;
                for (int i = 0; i < payload.Length; i++)
                {
                    payload[i] ^= 0x5A;
                }

                l.Dispose();
            }
        }
    }
}
