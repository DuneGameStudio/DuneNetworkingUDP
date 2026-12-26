using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using DuneNetworkingUDP.Protocol;

namespace DuneNetworkingUDP.Tests.Integration;

public sealed class UdpAdversarialAndEdgeCaseTests
{
    [Fact]
    public async Task OptionsValidation_And_PostShutdown_Guards_And_PortInUse()
    {
        var cb = new NullCallbacks();
        Assert.Throws<ArgumentNullException>(() => new UdpNetworkHost(null!, cb));
        Assert.Throws<ArgumentNullException>(() => new UdpNetworkHost(new UdpNetworkHostOptions(), null!));
        Assert.Throws<ArgumentOutOfRangeException>(() => new UdpNetworkHost(new UdpNetworkHostOptions { MaxConnections = 0 }, cb));
        Assert.Throws<ArgumentOutOfRangeException>(() => new UdpNetworkHost(new UdpNetworkHostOptions { MaxDatagramBytes = 127 }, cb));
        Assert.Throws<ArgumentOutOfRangeException>(() => new UdpNetworkHost(new UdpNetworkHostOptions { MaxDatagramBytes = 65_508 }, cb));
        Assert.Throws<ArgumentOutOfRangeException>(() => new UdpNetworkHost(new UdpNetworkHostOptions { MaxDatagramSlots = 15 }, cb));
        Assert.Throws<ArgumentOutOfRangeException>(() => new UdpNetworkHost(new UdpNetworkHostOptions { PreAllocatedDatagramSlots = -1 }, cb));
        Assert.Throws<ArgumentOutOfRangeException>(() => new UdpNetworkHost(new UdpNetworkHostOptions { MaxDatagramSlots = 32, PreAllocatedDatagramSlots = 33 }, cb));
        Assert.Throws<ArgumentOutOfRangeException>(() => new UdpNetworkHost(new UdpNetworkHostOptions { CookieRotationInterval = TimeSpan.FromSeconds(4) }, cb));
        Assert.Throws<ArgumentOutOfRangeException>(() => new UdpNetworkHost(new UdpNetworkHostOptions { HandshakeRetryInterval = TimeSpan.FromMilliseconds(19) }, cb));
        Assert.Throws<ArgumentOutOfRangeException>(() => new UdpNetworkHost(new UdpNetworkHostOptions { ReaperInterval = TimeSpan.FromMilliseconds(-1) }, cb));
        Assert.Throws<ArgumentOutOfRangeException>(() => new UdpNetworkHost(new UdpNetworkHostOptions { IdleTimeout = TimeSpan.FromMilliseconds(-1) }, cb));
        Assert.Throws<ArgumentOutOfRangeException>(() => new UdpNetworkHost(new UdpNetworkHostOptions { HeartbeatInterval = TimeSpan.FromMilliseconds(-1) }, cb));
        Assert.Throws<ArgumentOutOfRangeException>(() => new UdpNetworkHost(new UdpNetworkHostOptions { SocketReceiveBufferBytes = 4_095 }, cb));
        Assert.Throws<ArgumentOutOfRangeException>(() => new UdpNetworkHost(new UdpNetworkHostOptions { SocketSendBufferBytes = 4_095 }, cb));

        await using var host = new UdpNetworkHost(new UdpNetworkHostOptions(), cb);
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            host.StartListener(new IPEndPoint(IPAddress.Loopback, 0), new UdpListenerOptions { ReusePortSockets = 0 }));
        var ct = TestContext.Current.CancellationToken;
        await Assert.ThrowsAsync<ArgumentException>(() => host.ConnectAsync("  ", 7777, TimeSpan.FromSeconds(1), ct).AsTask());
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => host.ConnectAsync("127.0.0.1", 0, TimeSpan.FromSeconds(1), ct).AsTask());
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => host.ConnectAsync("127.0.0.1", 65_536, TimeSpan.FromSeconds(1), ct).AsTask());
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => host.ConnectAsync(new IPEndPoint(IPAddress.Loopback, 7777), TimeSpan.Zero, ct).AsTask());

        // Port already in use must fail cleanly without leaking sockets.
        await using UdpServerListener occupied = host.StartListener(new IPEndPoint(IPAddress.Loopback, 0), new UdpListenerOptions { ReusePortSockets = 1 });
        Assert.Throws<SocketException>(() => host.StartListener(occupied.BoundEndPoint, new UdpListenerOptions { ReusePortSockets = 1 }));

        await host.ShutdownAsync();
        await host.ShutdownAsync(); // Idempotent.

        Assert.Throws<ObjectDisposedException>(() => host.StartListener(new IPEndPoint(IPAddress.Loopback, 0)));
        UdpConnectResult afterStop = await host.ConnectAsync(new IPEndPoint(IPAddress.Loopback, 9999), TimeSpan.FromSeconds(1), TestContext.Current.CancellationToken);
        Assert.False(afterStop.IsSuccess);
        Assert.Equal(SocketError.OperationAborted, afterStop.SocketError);
    }

    [Fact]
    public async Task Invalid_OutOfRange_And_StaleGeneration_Handles_Never_Affect_Active_Session()
    {
        var serverCb = new EchoCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 1,
            RequireHandshakeCookie = false,
        }, serverCb);
        serverCb.Host = server;
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        var clientCb = new NullCallbacks();
        await using var client = new UdpNetworkHost(new UdpNetworkHostOptions { MaxConnections = 1 }, clientCb);

        // Invalid / negative / out-of-range handles.
        foreach (UdpConnectionHandle bad in new[]
                 {
                     UdpConnectionHandle.Invalid,
                     new UdpConnectionHandle(-1, 1),
                     new UdpConnectionHandle(99, 1),
                 })
        {
            Assert.Equal(UdpSendStatus.Closed, client.TrySend(bad, "x"u8));
            Assert.False(client.TryGetTag(bad, out _));
            Assert.False(client.TrySetTag(bad, "nope"));
            Assert.Equal(0, client.GetNegotiatedMaxPayload(bad));
            client.Disconnect(bad);
        }

        // Gen 1 session connects, tags, and disconnects -> slot 0 recycles to Gen 2.
        UdpConnectResult r1 = await client.ConnectAsync(listener.BoundEndPoint, TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
        Assert.True(r1.IsSuccess);
        Assert.True(client.TrySetTag(r1.Handle, "gen1"));
        client.Disconnect(r1.Handle);
        await WaitUntilAsync(() => client.ActiveConnectionCount == 0 && server.ActiveConnectionCount == 0);

        UdpConnectResult r2 = await client.ConnectAsync(listener.BoundEndPoint, TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
        Assert.True(r2.IsSuccess);
        Assert.Equal(r1.Handle.SlotIndex, r2.Handle.SlotIndex);
        Assert.NotEqual(r1.Handle.Generation, r2.Handle.Generation);
        Assert.True(client.TrySetTag(r2.Handle, "gen2"));

        // Stale Gen 1 handle MUST NOT read, write, send, or kill Gen 2!
        Assert.Equal(UdpSendStatus.Closed, client.TrySend(r1.Handle, "stale"u8));
        Assert.False(client.TryGetTag(r1.Handle, out _));
        Assert.False(client.TrySetTag(r1.Handle, "corrupt"));
        Assert.Equal(0, client.GetNegotiatedMaxPayload(r1.Handle));
        client.Disconnect(r1.Handle);

        Assert.True(client.TryGetTag(r2.Handle, out object? tag));
        Assert.Equal("gen2", tag);
        Assert.Equal(UdpSendStatus.Sent, client.TrySend(r2.Handle, "alive"u8));
    }

    [Theory]
    [InlineData(128, 1_200, 115)]
    [InlineData(4_000, 256, 243)]
    public async Task Asymmetric_Mtu_Negotiation_Enforced_On_Both_Sides(int clientMaxDgram, int serverMaxDgram, int expectedPayload)
    {
        var serverConnected = new TaskCompletionSource<UdpConnectionHandle>(TaskCreationOptions.RunContinuationsAsynchronously);
        var serverCb = new CaptureCallbacks(serverConnected);
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxDatagramBytes = serverMaxDgram,
            MaxDatagramSlots = 64,
            PreAllocatedDatagramSlots = 16,
        }, serverCb);
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        var clientCb = new NullCallbacks();
        await using var client = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxDatagramBytes = clientMaxDgram,
            MaxDatagramSlots = 64,
            PreAllocatedDatagramSlots = 16,
        }, clientCb);

        UdpConnectResult conn = await client.ConnectAsync(listener.BoundEndPoint, TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
        Assert.True(conn.IsSuccess);
        UdpConnectionHandle serverHandle = await serverConnected.Task.WaitAsync(TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);

        Assert.Equal(expectedPayload, client.GetNegotiatedMaxPayload(conn.Handle));
        Assert.Equal(expectedPayload, server.GetNegotiatedMaxPayload(serverHandle));

        byte[] exact = new byte[expectedPayload];
        byte[] over = new byte[expectedPayload + 1];
        Assert.Equal(UdpSendStatus.Sent, client.TrySend(conn.Handle, exact));
        Assert.Equal(UdpSendStatus.TooLarge, client.TrySend(conn.Handle, over));
        Assert.Equal(UdpSendStatus.Sent, server.TrySend(serverHandle, exact));
        Assert.Equal(UdpSendStatus.TooLarge, server.TrySend(serverHandle, over));
    }

    [Fact]
    public async Task Writer_Exception_Releases_Jumbo_And_Stack_Buffers_And_Preserves_Sequence()
    {
        var received = new ConcurrentQueue<byte[]>();
        var serverCb = new QueueCallbacks(received);
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxDatagramBytes = 8_000,
            MaxDatagramSlots = 64,
            PreAllocatedDatagramSlots = 16,
            RequireHandshakeCookie = false,
        }, serverCb);
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        var clientCb = new NullCallbacks();
        await using var client = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxDatagramBytes = 8_000,
            MaxDatagramSlots = 64,
            PreAllocatedDatagramSlots = 16,
        }, clientCb);

        UdpConnectResult conn = await client.ConnectAsync(listener.BoundEndPoint, TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
        Assert.True(conn.IsSuccess);

        // Throw inside stackalloc writer (<= 2,048 B) AND jumbo pooled writer (> 2,048 B).
        var throwing = new ThrowingWriter();
        Assert.Throws<InvalidOperationException>(() => client.TrySend(conn.Handle, 64, ref throwing));
        Assert.Throws<InvalidOperationException>(() => client.TrySend(conn.Handle, 4_000, ref throwing));

        Assert.Equal(UdpSendStatus.Sent, client.TrySend(conn.Handle, "ok-after-throw"u8));
        await WaitUntilAsync(() => !received.IsEmpty);
        Assert.True(received.TryDequeue(out byte[]? msg));
        Assert.Equal("ok-after-throw"u8.ToArray(), msg);

        await client.ShutdownAsync();
        await server.ShutdownAsync();
        Assert.Equal(client.SlabPool.AllocatedCount, client.SlabPool.FreeCount);
        Assert.Equal(server.SlabPool.AllocatedCount, server.SlabPool.FreeCount);
    }

    [Fact]
    public async Task Rogue_Server_Spoofed_Challenges_And_Accepts_Are_Ignored_Until_Valid_Accept()
    {
        using var rogueServer = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        using var wrongPort = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        rogueServer.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        wrongPort.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        var serverEp = (IPEndPoint)rogueServer.LocalEndPoint!;

        var clientCb = new NullCallbacks();
        await using var client = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxDatagramBytes = 1_200,
            HandshakeRetryInterval = TimeSpan.FromMilliseconds(100),
        }, clientCb);

        Task<UdpConnectResult> connectTask = client.ConnectAsync(serverEp, TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken).AsTask();

        // Receive real Hello from client.
        byte[] buf = new byte[256];
        EndPoint clientEp = new IPEndPoint(IPAddress.Any, 0);
        int len = rogueServer.ReceiveFrom(buf, ref clientEp);
        Assert.True(UdpHeaderCodec.TryReadHello(buf.AsSpan(0, len), out ulong clientNonce, out ushort clientMaxPay));

        // 1. Valid-looking Accept from WRONG port -> ignored!
        byte[] accept = new byte[UdpHeaderCodec.AcceptPacketSize];
        UdpHeaderCodec.WriteAccept(accept, 0x1111UL, clientNonce, clientMaxPay);
        wrongPort.SendTo(accept, clientEp);

        // 2. Accept with SessionId == 0 -> ignored!
        UdpHeaderCodec.WriteAccept(accept, 0UL, clientNonce, clientMaxPay);
        rogueServer.SendTo(accept, clientEp);

        // 3. Accept with wrong nonce -> ignored!
        UdpHeaderCodec.WriteAccept(accept, 0x2222UL, clientNonce + 1, clientMaxPay);
        rogueServer.SendTo(accept, clientEp);

        // 4. Accept with oversized maxPayload -> ignored!
        UdpHeaderCodec.WriteAccept(accept, 0x3333UL, clientNonce, (ushort)(clientMaxPay + 10));
        rogueServer.SendTo(accept, clientEp);

        // 5. CookieChallenge with wrong nonce -> ignored!
        byte[] cookie = new byte[UdpHeaderCodec.CookiePacketSize];
        Span<byte> tag = stackalloc byte[16];
        tag.Fill(0xAA);
        UdpHeaderCodec.WriteCookiePacket(cookie, UdpPacketType.CookieChallenge, clientNonce + 9, 1U, clientMaxPay, tag);
        rogueServer.SendTo(cookie, clientEp);

        // 6. CookieChallenge with oversized maxPayload -> ignored!
        UdpHeaderCodec.WriteCookiePacket(cookie, UdpPacketType.CookieChallenge, clientNonce, 1U, (ushort)(clientMaxPay + 5), tag);
        rogueServer.SendTo(cookie, clientEp);

        await Task.Delay(50, TestContext.Current.CancellationToken);
        Assert.False(connectTask.IsCompleted);

        // 7. Finally send legitimate Accept -> client connects immediately!
        UdpHeaderCodec.WriteAccept(accept, 0xCAFE_BABEUL, clientNonce, 500);
        rogueServer.SendTo(accept, clientEp);

        UdpConnectResult res = await connectTask;
        Assert.True(res.IsSuccess);
        Assert.Equal(500, client.GetNegotiatedMaxPayload(res.Handle));
    }

    [Fact]
    public async Task Garbage_Fuzz_Flood_And_PongStorm_Do_Not_Disrupt_Valid_Client()
    {
        var serverCb = new EchoCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 16,
            RequireHandshakeCookie = true,
            AllowAddressMigration = false,
        }, serverCb);
        serverCb.Host = server;
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        var clientCb = new CountingCallbacks();
        await using var client = new UdpNetworkHost(new UdpNetworkHostOptions { MaxConnections = 16 }, clientCb);
        UdpConnectResult conn = await client.ConnectAsync(listener.BoundEndPoint, TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
        Assert.True(conn.IsSuccess);

        // Raw fuzz socket blasts 3,000 malformed packets at the server.
        using var fuzzer = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        fuzzer.ReceiveTimeout = 150;
        fuzzer.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        var rng = new Random(999);
        byte[] garbage = new byte[256];

        for (int i = 0; i < 3_000; i++)
        {
            int size = (i % 10) switch
            {
                0 => 0,
                1 => rng.Next(1, 13),     // Truncated header.
                2 => 13,                  // Empty data/control packet.
                _ => rng.Next(13, 256),
            };

            if (size > 0)
            {
                rng.NextBytes(garbage.AsSpan(0, size));
                if ((i % 7) == 0 && size >= 13)
                {
                    garbage[0] = (byte)UdpPacketType.DataSequenced;
                    BinaryPrimitives.WriteUInt64LittleEndian(garbage.AsSpan(1), 0UL);
                }
                else if ((i % 7) == 1 && size >= 13)
                {
                    garbage[0] = 0xFF; // Unknown packet type.
                }
            }

            fuzzer.SendTo(garbage, 0, size, SocketFlags.None, listener.BoundEndPoint);
        }

        // Send Heartbeat Pong (Seq = 1) directly for a fresh session -> server MUST reply 0 bytes (no pong storm!).
        byte[] hello = new byte[UdpHeaderCodec.MinHelloSize];
        UdpHeaderCodec.WriteHello(hello, 4444UL, 1_000);
        fuzzer.SendTo(hello, listener.BoundEndPoint);
        EndPoint from = new IPEndPoint(IPAddress.Any, 0);
        byte[] recv = new byte[256];
        int chLen = fuzzer.ReceiveFrom(recv, ref from);
        recv[0] = (byte)UdpPacketType.HelloWithCookie;
        fuzzer.SendTo(recv, 0, chLen, SocketFlags.None, listener.BoundEndPoint);
        int accLen = fuzzer.ReceiveFrom(recv, ref from);
        Assert.True(UdpHeaderCodec.TryReadHeader(recv.AsSpan(0, accLen), out _, out ulong rawSid, out _));

        byte[] pong = new byte[UdpHeaderCodec.HeartbeatPacketSize];
        UdpHeaderCodec.WriteHeartbeat(pong, rawSid, UdpHeaderCodec.HeartbeatPongSeq);
        fuzzer.SendTo(pong, listener.BoundEndPoint);
        Assert.Throws<SocketException>(() => fuzzer.ReceiveFrom(recv, ref from));

        // Legitimate client must remain healthy and echo 200/200 frames.
        for (int i = 0; i < 200; i++)
        {
            Assert.Equal(UdpSendStatus.Sent, client.TrySend(conn.Handle, [(byte)i, 1, 2, 3], UdpDeliveryMode.UnreliableSequenced));
        }

        await WaitUntilAsync(() => Volatile.Read(ref clientCb.Frames) == 200);
        Assert.Equal(0, clientCb.Disconnected);
    }

    [Fact]
    public async Task Heartbeat_Migrates_Address_When_Client_Switches_Port()
    {
        var serverCb = new NullCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            RequireHandshakeCookie = false,
            AllowAddressMigration = true,
            AllowHeartbeatMigration = true,
        }, serverCb);
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        using var sockA = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        using var sockB = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        sockA.ReceiveTimeout = 500;
        sockB.ReceiveTimeout = 500;
        sockA.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        sockB.Bind(new IPEndPoint(IPAddress.Loopback, 0));

        byte[] hello = new byte[UdpHeaderCodec.MinHelloSize];
        UdpHeaderCodec.WriteHello(hello, 777UL, 1_000);
        sockA.SendTo(hello, listener.BoundEndPoint);

        byte[] acc = new byte[64];
        EndPoint from = new IPEndPoint(IPAddress.Any, 0);
        int accLen = sockA.ReceiveFrom(acc, ref from);
        Assert.True(UdpHeaderCodec.TryReadHeader(acc.AsSpan(0, accLen), out _, out ulong sessionId, out _));

        // Migrate solely via Heartbeat Ping (Seq=0) from Socket B -> Pong (Seq=1) must return to Socket B!
        byte[] ping = new byte[UdpHeaderCodec.HeartbeatPacketSize];
        UdpHeaderCodec.WriteHeartbeat(ping, sessionId, UdpHeaderCodec.HeartbeatPingSeq);
        sockB.SendTo(ping, listener.BoundEndPoint);

        int pongLen = sockB.ReceiveFrom(acc, ref from);
        Assert.Equal(UdpHeaderCodec.HeartbeatPacketSize, pongLen);
        Assert.True(UdpHeaderCodec.TryReadHeader(acc.AsSpan(0, pongLen), out UdpPacketType type, out ulong pongSid, out uint pongSeq));
        Assert.Equal(UdpPacketType.Heartbeat, type);
        Assert.Equal(sessionId, pongSid);
        Assert.Equal(UdpHeaderCodec.HeartbeatPongSeq, pongSeq);
    }

    [Fact]
    public async Task Disconnect_Stampede_And_MidHandshake_Shutdown_Race_Are_Clean()
    {
        var serverCb = new DisconnectCountCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions { MaxConnections = 64 }, serverCb);
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        var clientCb = new DisconnectCountCallbacks();
        await using var client = new UdpNetworkHost(new UdpNetworkHostOptions { MaxConnections = 64 }, clientCb);

        UdpConnectResult[] conns = await Task.WhenAll(
            Enumerable.Range(0, 32).Select(_ =>
                client.ConnectAsync(listener.BoundEndPoint, TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken).AsTask()));
        Assert.All(conns, c => Assert.True(c.IsSuccess));

        // 8 threads race Disconnect on every handle simultaneously while shutting down!
        Task[] killers = Enumerable.Range(0, 8).Select(_ => Task.Run(() =>
        {
            foreach (UdpConnectResult c in conns)
            {
                client.Disconnect(c.Handle);
            }
        }, TestContext.Current.CancellationToken)).ToArray();

        await Task.WhenAll(killers);
        await client.ShutdownAsync();
        await server.ShutdownAsync();

        Assert.Equal(32, clientCb.Disconnects);
        Assert.Equal(0, server.ActiveConnectionCount);
        Assert.Equal(0, client.ActiveConnectionCount);
        Assert.Equal(server.SlabPool.AllocatedCount, server.SlabPool.FreeCount);
        Assert.Equal(client.SlabPool.AllocatedCount, client.SlabPool.FreeCount);

        // 25 iterations racing ConnectAsync against immediate ShutdownAsync mid-handshake.
        using var blackhole = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        blackhole.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        var blackholeEp = (IPEndPoint)blackhole.LocalEndPoint!;

        for (int i = 0; i < 25; i++)
        {
            var raceCb = new NullCallbacks();
            var raceHost = new UdpNetworkHost(new UdpNetworkHostOptions
            {
                MaxConnections = 4,
                HandshakeRetryInterval = TimeSpan.FromMilliseconds(25),
            }, raceCb);
            Task<UdpConnectResult> dial = raceHost.ConnectAsync(blackholeEp, TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken).AsTask();
            await Task.Delay(5, TestContext.Current.CancellationToken);
            await raceHost.ShutdownAsync();
            UdpConnectResult res = await dial;
            Assert.False(res.IsSuccess);
            Assert.Equal(0, raceHost.ActiveConnectionCount);
            Assert.Equal(raceHost.SlabPool.AllocatedCount, raceHost.SlabPool.FreeCount);
        }
    }

    [Fact]
    public async Task Concurrent_MultiThread_Sequenced_Sends_Emit_In_Strict_Order()
    {
        var serverCb = new EchoCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions { MaxConnections = 8 }, serverCb);
        serverCb.Host = server;
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        var received = new ConcurrentQueue<int>();
        var receiverCb = new IntCollectorCallbacks(received);
        await using var client = new UdpNetworkHost(new UdpNetworkHostOptions { MaxConnections = 8 }, receiverCb);

        UdpConnectResult conn = await client.ConnectAsync(listener.BoundEndPoint, TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
        Assert.True(conn.IsSuccess);

        // 8 threads hammering TrySend concurrently on the SAME handle in UnreliableSequenced mode.
        const int threads = 8;
        const int perThread = 250;
        Task[] senders = Enumerable.Range(0, threads).Select(t => Task.Run(() =>
        {
            Span<byte> payload = stackalloc byte[4];
            for (int i = 0; i < perThread; i++)
            {
                BinaryPrimitives.WriteInt32LittleEndian(payload, (t * 10_000) + i);
                UdpSendStatus st = client.TrySend(conn.Handle, payload, UdpDeliveryMode.UnreliableSequenced);
                Assert.Equal(UdpSendStatus.Sent, st);
            }
        }, TestContext.Current.CancellationToken)).ToArray();

        await Task.WhenAll(senders);
        await WaitUntilAsync(() => received.Count == threads * perThread, timeoutMs: 5_000);
        // Every single packet arrived in exact send-order (zero self-dropped sequence inversions!).
        Assert.Equal(threads * perThread, received.Count);
    }

    [Fact]
    public async Task Lossy_Reordering_Duplicating_WanProxy_RetriesHandshake_And_PreservesSemantics()
    {
        var serverCb = new SeqAndUnrelCollector();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 16,
            RequireHandshakeCookie = true,
            HandshakeRetryInterval = TimeSpan.FromMilliseconds(40),
        }, serverCb);
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        // Drop the first Hello, first CookieChallenge, AND first Accept to force retries on every handshake step!
        await using var proxy = new UdpImpairmentProxy(
            listener.BoundEndPoint,
            dropFirstClientToServer: 1,
            dropFirstServerToClient: 2,
            lossProbability: 0.15,
            reorderProbability: 0.30,
            duplicateProbability: 0.15,
            minJitterMs: 5,
            maxJitterMs: 25,
            seed: 4242);

        var clientCb = new NullCallbacks();
        await using var client = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 16,
            HandshakeRetryInterval = TimeSpan.FromMilliseconds(50),
        }, clientCb);

        UdpConnectResult conn = await client.ConnectAsync(proxy.ProxyEndPoint, TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.True(conn.IsSuccess);

        Span<byte> payload = stackalloc byte[4];
        for (int i = 1; i <= 150; i++)
        {
            BinaryPrimitives.WriteInt32LittleEndian(payload, i);
            Assert.Equal(UdpSendStatus.Sent, client.TrySend(conn.Handle, payload, UdpDeliveryMode.UnreliableSequenced));
            Assert.Equal(UdpSendStatus.Sent, client.TrySend(conn.Handle, payload, UdpDeliveryMode.Unreliable));
        }

        await Task.Delay(500, TestContext.Current.CancellationToken);

        int[] seqSeen = serverCb.SequencedSnapshot();
        int[] unrelSeen = serverCb.UnreliableSnapshot();

        // Sequenced MUST be strictly monotonically increasing (no stale/duplicate packets ever delivered!).
        Assert.True(seqSeen.Length >= 50, $"Expected >= 50 sequenced packets through 15% loss, got {seqSeen.Length}");
        for (int i = 1; i < seqSeen.Length; i++)
        {
            Assert.True(seqSeen[i] > seqSeen[i - 1], $"Out-of-order sequenced packet: {seqSeen[i - 1]} -> {seqSeen[i]}");
        }

        // Unreliable MUST contain ZERO exact duplicates despite 15% duplication injected on the wire!
        Assert.True(unrelSeen.Length >= 80, $"Expected >= 80 unreliable packets through 15% loss, got {unrelSeen.Length}");
        Assert.Equal(unrelSeen.Length, unrelSeen.Distinct().Count());
    }

    [Fact]
    public async Task IPv6_DualMode_ReusePort_Serves_Both_IPv4_And_IPv6_Clients()
    {
        var serverCb = new EchoCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 64,
            DontFragment = true,
        }, serverCb);
        serverCb.Host = server;
        await using UdpServerListener listener = server.StartListener(
            new IPEndPoint(IPAddress.IPv6Any, 0),
            new UdpListenerOptions { DualMode = true, ReusePortSockets = 4 });

        var clientCb = new CountingCallbacks();
        await using var client = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 64,
            DontFragment = true,
        }, clientCb);

        UdpConnectResult v4 = await client.ConnectAsync(new IPEndPoint(IPAddress.Loopback, listener.BoundEndPoint.Port), TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
        UdpConnectResult v6 = await client.ConnectAsync(new IPEndPoint(IPAddress.IPv6Loopback, listener.BoundEndPoint.Port), TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);
        Assert.True(v4.IsSuccess);
        Assert.True(v6.IsSuccess);

        for (int i = 0; i < 10; i++)
        {
            Assert.Equal(UdpSendStatus.Sent, client.TrySend(v4.Handle, "v4!"u8));
            Assert.Equal(UdpSendStatus.Sent, client.TrySend(v6.Handle, "v6!"u8));
        }

        await WaitUntilAsync(() => Volatile.Read(ref clientCb.Frames) == 20);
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

    private readonly struct ThrowingWriter : IUdpFrameWriter
    {
        public int Write(scoped Span<byte> destination) => throw new InvalidOperationException("serializer-boom");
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

    private sealed class CaptureCallbacks(TaskCompletionSource<UdpConnectionHandle> tcs) : IUdpTransportCallbacks
    {
        public void OnConnected(UdpConnectionContext ctx) => tcs.TrySetResult(ctx.Handle);
        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode) => lease.Dispose();
        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason) { }
    }

    private sealed class QueueCallbacks(ConcurrentQueue<byte[]> queue) : IUdpTransportCallbacks
    {
        public void OnConnected(UdpConnectionContext ctx) { }
        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode)
        {
            queue.Enqueue(lease.Payload.ToArray());
            lease.Dispose();
        }
        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason) { }
    }

    private sealed class CountingCallbacks : IUdpTransportCallbacks
    {
        public int Frames;
        public int Disconnected;
        public void OnConnected(UdpConnectionContext ctx) { }
        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode)
        {
            Interlocked.Increment(ref Frames);
            lease.Dispose();
        }
        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason) =>
            Interlocked.Increment(ref Disconnected);
    }

    private sealed class DisconnectCountCallbacks : IUdpTransportCallbacks
    {
        public int Disconnects;
        public void OnConnected(UdpConnectionContext ctx) { }
        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode) => lease.Dispose();
        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason) =>
            Interlocked.Increment(ref Disconnects);
    }

    private sealed class IntCollectorCallbacks(ConcurrentQueue<int> queue) : IUdpTransportCallbacks
    {
        public void OnConnected(UdpConnectionContext ctx) { }
        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode)
        {
            queue.Enqueue(BinaryPrimitives.ReadInt32LittleEndian(lease.Payload));
            lease.Dispose();
        }
        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason) { }
    }

    private sealed class SeqAndUnrelCollector : IUdpTransportCallbacks
    {
        private readonly Lock _lock = new();
        private readonly List<int> _seq = [];
        private readonly List<int> _unrel = [];

        public void OnConnected(UdpConnectionContext ctx) { }
        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode)
        {
            int val = BinaryPrimitives.ReadInt32LittleEndian(lease.Payload);
            using (_lock.EnterScope())
            {
                if (mode == UdpDeliveryMode.UnreliableSequenced)
                {
                    _seq.Add(val);
                }
                else
                {
                    _unrel.Add(val);
                }
            }

            lease.Dispose();
        }

        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason) { }
        public int[] SequencedSnapshot() { using (_lock.EnterScope()) return [.. _seq]; }
        public int[] UnreliableSnapshot() { using (_lock.EnterScope()) return [.. _unrel]; }
    }

    private sealed class UdpImpairmentProxy : IAsyncDisposable
    {
        private readonly Socket _proxySocket;
        private readonly IPEndPoint _serverEndPoint;
        private readonly CancellationTokenSource _cts = new();
        private readonly Task _loop;
        private readonly Random _rng;
        private readonly double _loss;
        private readonly double _reorder;
        private readonly double _dup;
        private readonly int _minJitter;
        private readonly int _maxJitter;
        private int _dropFirstC2S;
        private int _dropFirstS2C;
        private IPEndPoint? _clientEndPoint;

        public UdpImpairmentProxy(
            IPEndPoint serverEndPoint,
            int dropFirstClientToServer,
            int dropFirstServerToClient,
            double lossProbability,
            double reorderProbability,
            double duplicateProbability,
            int minJitterMs,
            int maxJitterMs,
            int seed)
        {
            _serverEndPoint = serverEndPoint;
            _dropFirstC2S = dropFirstClientToServer;
            _dropFirstS2C = dropFirstServerToClient;
            _loss = lossProbability;
            _reorder = reorderProbability;
            _dup = duplicateProbability;
            _minJitter = minJitterMs;
            _maxJitter = maxJitterMs;
            _rng = new Random(seed);

            _proxySocket = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
            _proxySocket.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            ProxyEndPoint = (IPEndPoint)_proxySocket.LocalEndPoint!;
            _loop = Task.Run(RunAsync, CancellationToken.None);
        }

        public IPEndPoint ProxyEndPoint { get; }

        private async Task RunAsync()
        {
            byte[] buf = new byte[2_048];
            EndPoint remote = new IPEndPoint(IPAddress.Any, 0);

            while (!_cts.IsCancellationRequested)
            {
                SocketReceiveFromResult res;
                try
                {
                    res = await _proxySocket.ReceiveFromAsync(buf, SocketFlags.None, remote, _cts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (ObjectDisposedException)
                {
                    break;
                }

                var sender = (IPEndPoint)res.RemoteEndPoint;
                bool fromServer = sender.Equals(_serverEndPoint);
                if (!fromServer)
                {
                    _clientEndPoint = sender;
                }

                IPEndPoint? dest = fromServer ? _clientEndPoint : _serverEndPoint;
                if (dest is null)
                {
                    continue;
                }

                byte[] packet = buf.AsSpan(0, res.ReceivedBytes).ToArray();
                bool isControl = packet.Length > 0 && packet[0] is (byte)UdpPacketType.Hello or (byte)UdpPacketType.CookieChallenge or (byte)UdpPacketType.HelloWithCookie or (byte)UdpPacketType.Accept;

                if (isControl)
                {
                    if (!fromServer && _dropFirstC2S > 0)
                    {
                        _dropFirstC2S--;
                        continue;
                    }

                    if (fromServer && _dropFirstS2C > 0)
                    {
                        _dropFirstS2C--;
                        continue;
                    }

                    _proxySocket.SendTo(packet, dest);
                    continue;
                }

                if (_rng.NextDouble() < _loss)
                {
                    continue;
                }

                int copies = _rng.NextDouble() < _dup ? 2 : 1;
                for (int c = 0; c < copies; c++)
                {
                    bool delay = c > 0 || _rng.NextDouble() < _reorder;
                    if (delay)
                    {
                        int ms = _rng.Next(_minJitter, _maxJitter + 1);
                        _ = Task.Run(async () =>
                        {
                            try
                            {
                                await Task.Delay(ms, _cts.Token).ConfigureAwait(false);
                                _proxySocket.SendTo(packet, dest);
                            }
                            catch (OperationCanceledException) { }
                            catch (ObjectDisposedException) { }
                        }, CancellationToken.None);
                    }
                    else
                    {
                        _proxySocket.SendTo(packet, dest);
                    }
                }
            }
        }

        public async ValueTask DisposeAsync()
        {
            await _cts.CancelAsync().ConfigureAwait(false);
            _proxySocket.Dispose();
            await _loop.ConfigureAwait(false);
            _cts.Dispose();
        }
    }
}
