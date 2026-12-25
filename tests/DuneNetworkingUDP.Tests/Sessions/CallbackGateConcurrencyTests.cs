using System.Net;
using System.Net.Sockets;
using DuneNetworkingUDP.Buffers;
using DuneNetworkingUDP.Endpoints;
using DuneNetworkingUDP.Sessions;

namespace DuneNetworkingUDP.Tests.Sessions;

public sealed class CallbackGateConcurrencyTests
{
    [Fact]
    public async Task Sequential_Callback_Gate_Guarantees_No_Overlap_And_Single_Disconnect()
    {
        var table = new UdpSessionTable(1);
        var pool = new DatagramSlabPool(256, 512, 64);
        using var dummySocket = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        var ep = new IPEndPoint(IPAddress.Loopback, 45000);
        SocketAddress addr = ep.Serialize();

        var callbacks = new TrackingCallbacks(table);
        for (int session = 0; session < 1_000; session++)
        {
            callbacks.ResetForSession(reentrantOnFrame: (session % 3) == 0);
            Assert.True(table.TryRentSlot(out UdpSessionSlot? slot));
            ulong sid = (ulong)(session + 1);
            UdpConnectionHandle handle = slot!.ActivateAndNotify(
                sid, 243, dummySocket, addr, ep, ownsSocket: false,
                Environment.TickCount64, table, callbacks, beforeOnConnected: null);

            callbacks.SetContext(slot, handle);

            using var startBarrier = new Barrier(5);
            Task[] producers = Enumerable.Range(0, 4).Select(tid => Task.Run(() =>
            {
                startBarrier.SignalAndWait();
                for (int seq = 1; seq <= 20; seq++)
                {
                    if (!pool.TryRent(out DatagramSlot? dslot, out uint dtoken))
                    {
                        continue;
                    }

                    bool consumed = slot.TryDeliverFrame(
                        handle.Generation,
                        dummySocket,
                        addr,
                        allowAddressMigration: false,
                        UdpDeliveryMode.Unreliable,
                        unchecked((uint)(tid * 100 + seq)),
                        Environment.TickCount64,
                        dslot!,
                        dtoken,
                        16,
                        table,
                        callbacks,
                        UdpSocketFactory.NormalizeEndPoint);

                    if (!consumed)
                    {
                        dslot!.Release(dtoken);
                    }
                }
            }, TestContext.Current.CancellationToken)).ToArray();

            Task killer = Task.Run(() =>
            {
                startBarrier.SignalAndWait();
                Thread.SpinWait(session % 50);
                slot.BeginDisconnect(handle.Generation, UdpDisconnectReason.LocalDisconnect, table, callbacks, sendDisconnectPacket: null);
            }, TestContext.Current.CancellationToken);

            await Task.WhenAll([.. producers, killer]);
            slot.BeginDisconnect(handle.Generation, UdpDisconnectReason.LocalDisconnect, table, callbacks, sendDisconnectPacket: null);

            Assert.Equal(0, callbacks.OverlapDetected);
            Assert.Equal(1, callbacks.ConnectedCount);
            Assert.Equal(1, callbacks.DisconnectedCount);
            Assert.True(callbacks.TagVisibleOnDisconnect);
            Assert.Equal(0, table.ActiveCount);
            Assert.Equal(pool.AllocatedCount, pool.FreeCount);
        }
    }

    private sealed class TrackingCallbacks(UdpSessionTable table) : IUdpTransportCallbacks
    {
        private int _activeCallbacks;
        private bool _reentrantOnFrame;
        private UdpSessionSlot? _slot;
        private UdpConnectionHandle _handle;
        private int _frameCount;

        public int OverlapDetected;
        public int ConnectedCount;
        public int DisconnectedCount;
        public bool TagVisibleOnDisconnect;

        public void ResetForSession(bool reentrantOnFrame)
        {
            _activeCallbacks = 0;
            _reentrantOnFrame = reentrantOnFrame;
            _frameCount = 0;
            OverlapDetected = 0;
            ConnectedCount = 0;
            DisconnectedCount = 0;
            TagVisibleOnDisconnect = false;
        }

        public void SetContext(UdpSessionSlot slot, UdpConnectionHandle handle)
        {
            _slot = slot;
            _handle = handle;
        }

        public void OnConnected(UdpConnectionContext ctx)
        {
            Enter();
            Interlocked.Increment(ref ConnectedCount);
            ctx.Tag = "session-tag";
            Exit();
        }

        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode)
        {
            Enter();
            int n = Interlocked.Increment(ref _frameCount);
            if (_reentrantOnFrame && n == 2 && _slot is not null)
            {
                _slot.BeginDisconnect(_handle.Generation, UdpDisconnectReason.ProtocolError, table, this, sendDisconnectPacket: null);
            }

            lease.Dispose();
            Exit();
        }

        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason)
        {
            Enter();
            Interlocked.Increment(ref DisconnectedCount);
            TagVisibleOnDisconnect = string.Equals(ctx.Tag as string, "session-tag", StringComparison.Ordinal);
            Exit();
        }

        private void Enter()
        {
            if (Interlocked.Increment(ref _activeCallbacks) != 1)
            {
                Interlocked.Exchange(ref OverlapDetected, 1);
            }
        }

        private void Exit()
        {
            Interlocked.Decrement(ref _activeCallbacks);
        }
    }
}
