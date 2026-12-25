using System.Net;
using System.Net.Sockets;
using DuneNetworkingUDP.Protocol;

namespace DuneNetworkingUDP.Tests.Integration;

public sealed class UdpSequencingAndReplayTests
{
    [Fact]
    public async Task Server_Filters_Sequenced_And_Unreliable_Independently_Over_Real_Udp()
    {
        var cb = new CollectorCallbacks();
        await using var server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            RequireHandshakeCookie = false,
        }, cb);
        await using UdpServerListener listener = server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        using var raw = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        raw.ReceiveTimeout = 1_000;
        raw.Bind(new IPEndPoint(IPAddress.Loopback, 0));

        byte[] hello = new byte[UdpHeaderCodec.MinHelloSize];
        UdpHeaderCodec.WriteHello(hello, 999UL, 1_000);
        raw.SendTo(hello, listener.BoundEndPoint);

        byte[] acc = new byte[64];
        EndPoint from = new IPEndPoint(IPAddress.Any, 0);
        int accLen = raw.ReceiveFrom(acc, ref from);
        Assert.True(UdpHeaderCodec.TryReadHeader(acc.AsSpan(0, accLen), out _, out ulong sessionId, out _));

        // Sequenced: 10, 8, 10, 9, 12, 11, 13 -> [10, 12, 13].
        uint[] seqOrder = [10, 8, 10, 9, 12, 11, 13];
        foreach (uint s in seqOrder)
        {
            SendRaw(raw, listener.BoundEndPoint, UdpPacketType.DataSequenced, sessionId, s);
        }

        // Unreliable: 10, 8, 10, 9, 12, 8, 11, 75, 11(age 64 -> drop), 12(age 63 -> accept) -> [10, 8, 9, 12, 11, 75, 12 was already seen so drop].
        uint[] unrelOrder = [10, 8, 10, 9, 12, 8, 11, 75, 11, 12, 13];
        foreach (uint s in unrelOrder)
        {
            SendRaw(raw, listener.BoundEndPoint, UdpPacketType.DataUnreliable, sessionId, s);
        }

        long deadline = Environment.TickCount64 + 2_000;
        while (cb.Sequenced.Count < 3 || cb.Unreliable.Count < 7)
        {
            if (Environment.TickCount64 - deadline >= 0)
            {
                Assert.Fail($"Timed out waiting for filtered packets (seq={cb.Sequenced.Count}, unrel={cb.Unreliable.Count}).");
            }

            await Task.Delay(10, TestContext.Current.CancellationToken);
        }

        await Task.Delay(50, TestContext.Current.CancellationToken);
        Assert.Equal([10, 12, 13], cb.SequencedSnapshot());
        Assert.Equal([10, 8, 9, 12, 11, 75, 13], cb.UnreliableSnapshot());
    }

    private static void SendRaw(Socket socket, EndPoint target, UdpPacketType type, ulong sessionId, uint seq)
    {
        Span<byte> buf = stackalloc byte[UdpHeaderCodec.HeaderSize + 1];
        UdpHeaderCodec.WriteHeader(buf, type, sessionId, seq);
        buf[UdpHeaderCodec.HeaderSize] = (byte)seq;
        socket.SendTo(buf, SocketFlags.None, target);
    }

    private sealed class CollectorCallbacks : IUdpTransportCallbacks
    {
        private readonly Lock _lock = new();
        public List<int> Sequenced { get; } = [];
        public List<int> Unreliable { get; } = [];

        public void OnConnected(UdpConnectionContext ctx) { }

        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode)
        {
            int val = lease.Payload[0];
            using (_lock.EnterScope())
            {
                if (mode == UdpDeliveryMode.UnreliableSequenced)
                {
                    Sequenced.Add(val);
                }
                else
                {
                    Unreliable.Add(val);
                }
            }

            lease.Dispose();
        }

        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason) { }

        public int[] SequencedSnapshot() { using (_lock.EnterScope()) return [.. Sequenced]; }
        public int[] UnreliableSnapshot() { using (_lock.EnterScope()) return [.. Unreliable]; }
    }
}
