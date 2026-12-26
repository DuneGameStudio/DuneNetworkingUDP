using System.Net;
using System.Net.Sockets;
using DuneNetworkingUDP.Buffers;
using DuneNetworkingUDP.Endpoints;
using DuneNetworkingUDP.Protocol;
using DuneNetworkingUDP.Sessions;

namespace DuneNetworkingUDP.Tests.Integration;

public sealed class UdpWave1BRegressionTests
{
    [Fact]
    public async Task TryAuthenticateFrame_False_Leaves_Replay_Address_IdleTimeout_Untouched_And_Frees_Slot()
    {
        var ct = TestContext.Current.CancellationToken;
        var cb = new AuthCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 8,
            MaxDatagramBytes = 256,
            MaxDatagramSlots = 32,
            PreAllocatedDatagramSlots = 16,
            RequireHandshakeCookie = false,
            AllowAddressMigration = true,
            ReaperInterval = TimeSpan.FromMilliseconds(25),
            IdleTimeout = TimeSpan.FromMilliseconds(220),
            HeartbeatInterval = TimeSpan.Zero,
        }, cb);
        cb.Host = server;
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        using var realClient = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        using var attacker = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        realClient.ReceiveTimeout = 1_000;
        attacker.ReceiveTimeout = 150;
        realClient.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        attacker.Bind(new IPEndPoint(IPAddress.Loopback, 0));

        byte[] hello = new byte[UdpHeaderCodec.MinHelloSize];
        UdpHeaderCodec.WriteHello(hello, 0x1122_3344UL, 240);
        realClient.SendTo(hello, listener.BoundEndPoint);

        byte[] buf = new byte[256];
        EndPoint from = new IPEndPoint(IPAddress.Any, 0);
        int accLen = realClient.ReceiveFrom(buf, ref from);
        Assert.True(UdpHeaderCodec.TryReadHeader(buf.AsSpan(0, accLen), out _, out ulong sessionId, out _));

        // 1. Forged seq=1 from attacker (byte[0] != 0xAA) -> rejected by TryAuthenticateFrame.
        //    Must NOT consume seq=1, must NOT migrate address to attacker, and must free its DatagramSlot.
        byte[] forged = new byte[UdpHeaderCodec.HeaderSize + 8];
        UdpHeaderCodec.WriteHeader(forged, UdpPacketType.DataSequenced, sessionId, seq: 1);
        forged[UdpHeaderCodec.HeaderSize] = 0xFF;
        attacker.SendTo(forged, listener.BoundEndPoint);

        // 2. Out-of-range authenticatedLength from attacker (byte[0] == 0xEE) -> also rejected without committing state.
        byte[] badLen = new byte[UdpHeaderCodec.HeaderSize + 8];
        UdpHeaderCodec.WriteHeader(badLen, UdpPacketType.DataSequenced, sessionId, seq: 1);
        badLen[UdpHeaderCodec.HeaderSize] = 0xEE;
        attacker.SendTo(badLen, listener.BoundEndPoint);

        await WaitUntilAsync(() => Volatile.Read(ref cb.AuthAttempts) >= 2);
        Assert.Equal(0, Volatile.Read(ref cb.Frames));

        // 3. Real client sends valid seq=1 (with 2-byte auth tag stripped -> authenticatedLength = 6).
        //    If forged or badLen had mutated ReplayWindow64, seq=1 would have been dropped!
        //    If forged or badLen had migrated address, the echo would NOT reach realClient!
        byte[] valid = new byte[UdpHeaderCodec.HeaderSize + 8];
        UdpHeaderCodec.WriteHeader(valid, UdpPacketType.DataSequenced, sessionId, seq: 1);
        valid[UdpHeaderCodec.HeaderSize] = 0xAA;
        valid[UdpHeaderCodec.HeaderSize + 1] = 0x55;
        realClient.SendTo(valid, listener.BoundEndPoint);

        int echoLen = realClient.ReceiveFrom(buf, ref from);
        Assert.Equal(UdpHeaderCodec.HeaderSize + 6, echoLen);
        Assert.Equal(0xAA, buf[UdpHeaderCodec.HeaderSize]);
        Assert.Equal(0x55, buf[UdpHeaderCodec.HeaderSize + 1]);
        Assert.Equal(1, Volatile.Read(ref cb.Frames));
        Assert.Equal(6, Volatile.Read(ref cb.LastFrameLength));

        // 4. Keep sending forged packets past IdleTimeout (220 ms); they must NOT refresh idle timeout.
        long start = Environment.TickCount64;
        while (server.ActiveConnectionCount > 0 && Environment.TickCount64 - start < 1_500)
        {
            byte[] keepForged = new byte[UdpHeaderCodec.HeaderSize + 4];
            UdpHeaderCodec.WriteHeader(keepForged, UdpPacketType.DataSequenced, sessionId, seq: 2);
            keepForged[UdpHeaderCodec.HeaderSize] = 0xFF;
            realClient.SendTo(keepForged, listener.BoundEndPoint);
            await Task.Delay(35, ct);
        }

        Assert.Equal(0, server.ActiveConnectionCount);
        Assert.Equal(UdpDisconnectReason.IdleTimeout, cb.LastDisconnectReason);

        await server.ShutdownAsync();
        Assert.Equal(server.SlabPool.AllocatedCount, server.SlabPool.FreeCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Heartbeat_Migration_Respects_AllowHeartbeatMigration(bool allowHeartbeatMigration)
    {
        var cb = new EchoCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 8,
            RequireHandshakeCookie = false,
            AllowAddressMigration = true,
            AllowHeartbeatMigration = allowHeartbeatMigration,
            ReaperInterval = TimeSpan.Zero,
        }, cb);
        cb.Host = server;
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        using var sockA = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        using var sockB = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        sockA.ReceiveTimeout = 500;
        sockB.ReceiveTimeout = 250;
        sockA.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        sockB.Bind(new IPEndPoint(IPAddress.Loopback, 0));

        byte[] hello = new byte[UdpHeaderCodec.MinHelloSize];
        UdpHeaderCodec.WriteHello(hello, 0x9988_7766UL, 1_000);
        sockA.SendTo(hello, listener.BoundEndPoint);

        byte[] buf = new byte[128];
        EndPoint from = new IPEndPoint(IPAddress.Any, 0);
        int accLen = sockA.ReceiveFrom(buf, ref from);
        Assert.True(UdpHeaderCodec.TryReadHeader(buf.AsSpan(0, accLen), out _, out ulong sessionId, out _));

        // Send a valid Heartbeat Ping from sockB.
        byte[] ping = new byte[UdpHeaderCodec.HeartbeatPacketSize];
        UdpHeaderCodec.WriteHeartbeat(ping, sessionId, UdpHeaderCodec.HeartbeatPingSeq);
        sockB.SendTo(ping, listener.BoundEndPoint);

        if (allowHeartbeatMigration)
        {
            int pongLen = sockB.ReceiveFrom(buf, ref from);
            Assert.Equal(UdpHeaderCodec.HeartbeatPacketSize, pongLen);
            Assert.Equal((byte)UdpPacketType.Heartbeat, buf[0]);

            // Confirm subsequent server traffic goes to migrated sockB.
            byte[] data = new byte[UdpHeaderCodec.HeaderSize + 4];
            UdpHeaderCodec.WriteHeader(data, UdpPacketType.DataSequenced, sessionId, seq: 1);
            data[UdpHeaderCodec.HeaderSize] = 0x77;
            sockB.SendTo(data, listener.BoundEndPoint);
            int echoLen = sockB.ReceiveFrom(buf, ref from);
            Assert.Equal(data.Length, echoLen);
            Assert.Equal(0x77, buf[UdpHeaderCodec.HeaderSize]);
        }
        else
        {
            Assert.Throws<SocketException>(() => sockB.ReceiveFrom(buf, ref from));

            // Confirm sockA is still the pinned address and receives echoes.
            byte[] data = new byte[UdpHeaderCodec.HeaderSize + 4];
            UdpHeaderCodec.WriteHeader(data, UdpPacketType.DataSequenced, sessionId, seq: 1);
            data[UdpHeaderCodec.HeaderSize] = 0x33;
            sockA.SendTo(data, listener.BoundEndPoint);
            int echoLen = sockA.ReceiveFrom(buf, ref from);
            Assert.Equal(data.Length, echoLen);
            Assert.Equal(0x33, buf[UdpHeaderCodec.HeaderSize]);
        }
    }

    [Fact]
    public async Task Client_External_Disconnect_Racing_CallbackExit_Transmits_Disconnect_Before_Socket_Dispose()
    {
        var ct = TestContext.Current.CancellationToken;
        using var receiver = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        receiver.ReceiveTimeout = 2_000;
        receiver.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        var receiverEp = (IPEndPoint)receiver.LocalEndPoint!;

        var table = new UdpSessionTable(1);
        var pool = new DatagramSlabPool(256, 16, 4);
        var clientSocket = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        clientSocket.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        SocketAddress targetAddr = receiverEp.Serialize();

        var enteredFrame = new ManualResetEventSlim(false);
        var releaseFrame = new ManualResetEventSlim(false);
        var disconnectFinished = new ManualResetEventSlim(false);
        var cb = new BlockingFrameCallbacks(enteredFrame, releaseFrame, disconnectFinished);

        Assert.True(table.TryRentSlot(out UdpSessionSlot? slot));
        UdpConnectionHandle handle = slot!.ActivateAndNotify(
            sessionId: 0xDEAD_BEEFUL,
            negotiatedMaxPayload: 200,
            clientSocket,
            targetAddr,
            receiverEp,
            ownsSocket: true,
            Environment.TickCount64,
            table,
            cb,
            beforeOnConnected: null,
            insertIntoMap: false);

        // Client session must NOT be inserted into SessionId map.
        Assert.False(table.TryLookupBySessionId(0xDEAD_BEEFUL, out _, out _));

        Assert.True(pool.TryRent(out DatagramSlot? dslot, out uint dtoken));
        Task<bool> frameTask = Task.Run(() => slot.TryDeliverFrame(
            handle.Generation,
            clientSocket,
            targetAddr,
            allowAddressMigration: false,
            UdpDeliveryMode.UnreliableSequenced,
            seq: 1,
            Environment.TickCount64,
            dslot!,
            dtoken,
            8,
            table,
            cb,
            UdpSocketFactory.NormalizeEndPoint), ct);

        Assert.True(enteredFrame.Wait(TimeSpan.FromSeconds(2), ct));

        var sendEntered = new ManualResetEventSlim(false);
        var allowSend = new ManualResetEventSlim(false);
        bool sendSawLiveSocket = false;
        UdpSendStatus disconnectSendStatus = UdpSendStatus.Closed;

        // Start external BeginDisconnect while callback is active.
        Task<bool> discTask = Task.Run(() => slot.BeginDisconnect(
            handle.Generation,
            UdpDisconnectReason.LocalDisconnect,
            table,
            cb,
            (sid, sock, addr, reason) =>
            {
                sendEntered.Set();
                Assert.True(allowSend.Wait(TimeSpan.FromSeconds(2), ct));
                Span<byte> pkt = stackalloc byte[UdpHeaderCodec.DisconnectPacketSize];
                UdpHeaderCodec.WriteDisconnect(pkt, sid, reason);
                disconnectSendStatus = UdpSocketFactory.TrySendDatagram(sock, pkt, addr);
                sendSawLiveSocket = disconnectSendStatus == UdpSendStatus.Sent;
            }), ct);

        Assert.True(sendEntered.Wait(TimeSpan.FromSeconds(2), ct));

        // Let the callback exit and fire OnDisconnected FIRST, while sendDisconnectPacket is still paused.
        releaseFrame.Set();
        Assert.True(await frameTask);
        Assert.True(disconnectFinished.Wait(TimeSpan.FromSeconds(2), ct));

        // Slot must NOT have been recycled yet because sendDisconnectPacket is still pending.
        Assert.Equal(1, table.ActiveCount);

        // Now allow sendDisconnectPacket to transmit; owned socket must still be alive!
        allowSend.Set();
        Assert.True(await discTask);
        Assert.True(sendSawLiveSocket);
        Assert.Equal(UdpSendStatus.Sent, disconnectSendStatus);

        // Verify the Disconnect datagram actually arrived over UDP.
        byte[] recvBuf = new byte[64];
        EndPoint from = new IPEndPoint(IPAddress.Any, 0);
        int n = receiver.ReceiveFrom(recvBuf, ref from);
        Assert.Equal(UdpHeaderCodec.DisconnectPacketSize, n);
        Assert.Equal((byte)UdpPacketType.Disconnect, recvBuf[0]);

        // Slot is now recycled and owned socket is disposed.
        Assert.Equal(0, table.ActiveCount);
        Assert.Throws<ObjectDisposedException>(() => _ = clientSocket.LocalEndPoint);
    }

    [Fact]
    public async Task DatagramSlot_Concurrent_And_Stale_Release_Never_Double_Returns()
    {
        var pool = new DatagramSlabPool(256, 1, 1);
        Assert.True(pool.TryRent(out DatagramSlot? slot, out uint token1));
        Assert.Equal(0, pool.FreeCount);

        // 8 threads race to release the same token; exactly one must succeed.
        using var barrier = new Barrier(8);
        int successes = 0;
        Task[] releasers = Enumerable.Range(0, 8).Select(_ => Task.Run(() =>
        {
            barrier.SignalAndWait();
            if (slot!.TryRelease(token1))
            {
                Interlocked.Increment(ref successes);
            }
        }, TestContext.Current.CancellationToken)).ToArray();

        await Task.WhenAll(releasers);
        Assert.Equal(1, successes);
        Assert.Equal(1, pool.FreeCount);

        // Re-acquire the slot (new token2), then attempt stale release with token1 -> must fail and leave slot leased.
        Assert.True(pool.TryRent(out DatagramSlot? reacquired, out uint token2));
        Assert.Same(slot, reacquired);
        Assert.NotEqual(token1, token2);
        Assert.Equal(0, pool.FreeCount);

        Assert.False(reacquired!.TryRelease(token1));
        Assert.False(reacquired.TryRelease(0));
        Assert.Equal(0, pool.FreeCount);

        Assert.True(reacquired.TryRelease(token2));
        Assert.False(reacquired.TryRelease(token2));
        Assert.Equal(1, pool.FreeCount);
    }

    [Fact]
    public async Task Concurrent_ServerListener_StopAsync_Awaits_Completion_Cleanly()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 8,
            ReaperInterval = TimeSpan.Zero,
        }, new NullCallbacks());

        UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));
        IPEndPoint bound = listener.BoundEndPoint;

        Task[] stops = Enumerable.Range(0, 16).Select(_ => Task.Run(async () =>
        {
            await listener.StopAsync();
        }, ct)).ToArray();

        await Task.WhenAll(stops).WaitAsync(TimeSpan.FromSeconds(5), ct);

        // Repeated StopAsync/DisposeAsync after completion are safe no-ops.
        await listener.StopAsync();
        await listener.DisposeAsync();

        // Port must be cleanly released and reusable.
        using var verifySocket = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        verifySocket.Bind(bound);
    }

    [Fact]
    public async Task Client_Stale_CookiePacket_Falls_Back_To_Hello_After_Server_Restart()
    {
        var ct = TestContext.Current.CancellationToken;
        using var mockServer = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        mockServer.ReceiveTimeout = 2_000;
        mockServer.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        var serverEp = (IPEndPoint)mockServer.LocalEndPoint!;

        await using var client = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 2,
            HandshakeRetryInterval = TimeSpan.FromMilliseconds(30),
            ReaperInterval = TimeSpan.Zero,
        }, new NullCallbacks());

        Task<UdpConnectResult> connectTask = client.ConnectAsync(serverEp, TimeSpan.FromSeconds(4), ct).AsTask();

        byte[] buf = new byte[256];
        EndPoint clientEp = new IPEndPoint(IPAddress.Any, 0);

        // Receive initial Hello and send CookieChallenge #1 (bucket 1).
        int n = mockServer.ReceiveFrom(buf, ref clientEp);
        Assert.Equal((byte)UdpPacketType.Hello, buf[0]);
        Assert.True(UdpHeaderCodec.TryReadHello(buf.AsSpan(0, n), out ulong nonce, out ushort maxPay));

        byte[] challenge1 = new byte[UdpHeaderCodec.CookiePacketSize];
        Span<byte> tag1 = stackalloc byte[16];
        tag1.Fill(0x11);
        UdpHeaderCodec.WriteCookiePacket(challenge1, UdpPacketType.CookieChallenge, nonce, 1U, maxPay, tag1);
        mockServer.SendTo(challenge1, clientEp);

        // Expect initial HelloWithCookie + 3 consecutive retries, then fallback to Hello.
        int cookiePackets = 0;
        bool sawFallbackHello = false;
        long deadline = Environment.TickCount64 + 2_500;
        while (Environment.TickCount64 - deadline < 0)
        {
            n = mockServer.ReceiveFrom(buf, ref clientEp);
            var type = (UdpPacketType)buf[0];
            if (type == UdpPacketType.HelloWithCookie)
            {
                cookiePackets++;
            }
            else if (type == UdpPacketType.Hello)
            {
                sawFallbackHello = true;
                break;
            }
        }

        Assert.True(sawFallbackHello, $"Expected client to fall back to Hello after stale cookie retries (saw {cookiePackets} HelloWithCookie).");
        Assert.Equal(4, cookiePackets); // 1 initial + 3 retries

        // Respond as a freshly restarted server with CookieChallenge #2 (bucket 2).
        byte[] challenge2 = new byte[UdpHeaderCodec.CookiePacketSize];
        Span<byte> tag2 = stackalloc byte[16];
        tag2.Fill(0x22);
        UdpHeaderCodec.WriteCookiePacket(challenge2, UdpPacketType.CookieChallenge, nonce, 2U, maxPay, tag2);
        mockServer.SendTo(challenge2, clientEp);

        n = mockServer.ReceiveFrom(buf, ref clientEp);
        Assert.Equal(UdpHeaderCodec.CookiePacketSize, n);
        Assert.Equal((byte)UdpPacketType.HelloWithCookie, buf[0]);
        Assert.True(UdpHeaderCodec.TryReadCookiePacket(buf.AsSpan(0, n), out _, out uint echoedBucket, out _, out _));
        Assert.Equal(2U, echoedBucket);

        byte[] accept = new byte[UdpHeaderCodec.AcceptPacketSize];
        UdpHeaderCodec.WriteAccept(accept, 0xCAFE_BABEUL, nonce, maxPay);
        mockServer.SendTo(accept, clientEp);

        UdpConnectResult res = await connectTask;
        Assert.True(res.IsSuccess);
        // Client-dialed session must not live in the server SessionId lookup map.
        Assert.False(client.SessionTable.TryLookupBySessionId(0xCAFE_BABEUL, out _, out _));
    }

    [Fact]
    public async Task PoolExhaustedDrops_Counter_And_Callback_Fire_On_Inbound_Exhaustion()
    {
        var ct = TestContext.Current.CancellationToken;
        int callbackHits = 0;
        var serverCb = new HoldingCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            RequireHandshakeCookie = false,
            MaxDatagramBytes = 256,
            MaxDatagramSlots = 16,
            PreAllocatedDatagramSlots = 16,
            OnDatagramPoolExhausted = () => Interlocked.Increment(ref callbackHits),
        }, serverCb);
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        await using var client = new UdpNetworkHost(new UdpNetworkHostOptions { MaxDatagramBytes = 256 }, new NullCallbacks());
        UdpConnectResult conn = await client.ConnectAsync(listener.BoundEndPoint, TimeSpan.FromSeconds(3), ct);
        Assert.True(conn.IsSuccess);

        for (int i = 0; i < 64; i++)
        {
            client.TrySend(conn.Handle, [(byte)i, 0xAA, 0xBB, 0xCC], UdpDeliveryMode.Unreliable);
        }

        await WaitUntilAsync(() => server.PoolExhaustedDrops > 0);
        Assert.True(Volatile.Read(ref callbackHits) > 0);
        Assert.Equal(server.PoolExhaustedDrops, Volatile.Read(ref callbackHits));

        serverCb.DisposeAll();
        await server.ShutdownAsync();
        await client.ShutdownAsync();
        Assert.Equal(server.SlabPool.AllocatedCount, server.SlabPool.FreeCount);
    }

    [Fact]
    public void ReaperInterval_Exceeding_Timer_MaxMs_Throws_ArgumentOutOfRangeException()
    {
        var options = new UdpNetworkHostOptions
        {
            ReaperInterval = TimeSpan.FromMilliseconds((double)uint.MaxValue),
        };

        Assert.Throws<ArgumentOutOfRangeException>(() => new UdpNetworkHost(options, new NullCallbacks()));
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

    private sealed class AuthCallbacks : IUdpTransportCallbacks
    {
        public UdpNetworkHost? Host { get; set; }
        public int AuthAttempts;
        public int Frames;
        public int LastFrameLength;
        public UdpDisconnectReason LastDisconnectReason;

        public void OnConnected(UdpConnectionContext ctx) { }

        public bool TryAuthenticateFrame(UdpConnectionContext ctx, Span<byte> payload, UdpDeliveryMode mode, out int authenticatedLength)
        {
            Interlocked.Increment(ref AuthAttempts);
            if (payload.Length >= 2 && payload[0] == 0xAA)
            {
                authenticatedLength = payload.Length - 2;
                return true;
            }

            if (payload.Length >= 1 && payload[0] == 0xEE)
            {
                authenticatedLength = payload.Length + 1;
                return true;
            }

            authenticatedLength = 0;
            return false;
        }

        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode)
        {
            Volatile.Write(ref LastFrameLength, lease.Length);
            Interlocked.Increment(ref Frames);
            Host?.TrySend(ctx.Handle, lease.Payload, mode);
            lease.Dispose();
        }

        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason)
        {
            LastDisconnectReason = reason;
        }
    }

    private sealed class BlockingFrameCallbacks(
        ManualResetEventSlim enteredFrame,
        ManualResetEventSlim releaseFrame,
        ManualResetEventSlim disconnectFinished) : IUdpTransportCallbacks
    {
        public void OnConnected(UdpConnectionContext ctx) { }

        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode)
        {
            enteredFrame.Set();
            releaseFrame.Wait(TimeSpan.FromSeconds(3));
            lease.Dispose();
        }

        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason)
        {
            disconnectFinished.Set();
        }
    }

    private sealed class HoldingCallbacks : IUdpTransportCallbacks
    {
        private readonly Lock _lock = new();
        private readonly List<UdpFrameLease> _held = [];

        public void OnConnected(UdpConnectionContext ctx) { }

        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode)
        {
            using (_lock.EnterScope())
            {
                _held.Add(lease);
            }
        }

        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason) { }

        public void DisposeAll()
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
                l.Dispose();
            }
        }
    }
}
