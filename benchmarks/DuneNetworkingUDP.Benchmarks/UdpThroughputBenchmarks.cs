using System.Buffers.Binary;
using System.Net;
using BenchmarkDotNet.Attributes;

namespace DuneNetworkingUDP.Benchmarks;

[MemoryDiagnoser]
public class UdpThroughputBenchmarks : IDisposable
{
    private UdpNetworkHost _server = null!;
    private UdpServerListener _listener = null!;
    private UdpNetworkHost _client = null!;
    private UdpConnectionHandle _clientHandle;
    private SignalCallback _clientCb = null!;
    private EchoCallback _serverCb = null!;

    [GlobalSetup]
    public void Setup()
    {
        _serverCb = new EchoCallback();
        _server = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 16,
            ReaperInterval = TimeSpan.Zero,
            IdleTimeout = TimeSpan.Zero,
            HeartbeatInterval = TimeSpan.Zero,
        }, _serverCb);
        _serverCb.Host = _server;
        _listener = _server.StartListener(new IPEndPoint(IPAddress.Loopback, 0));

        _clientCb = new SignalCallback();
        _client = new UdpNetworkHost(new UdpNetworkHostOptions
        {
            MaxConnections = 16,
            ReaperInterval = TimeSpan.Zero,
            IdleTimeout = TimeSpan.Zero,
            HeartbeatInterval = TimeSpan.Zero,
        }, _clientCb);

        UdpConnectResult res = _client.ConnectAsync(_listener.BoundEndPoint, TimeSpan.FromSeconds(5)).AsTask().GetAwaiter().GetResult();
        if (!res.IsSuccess)
        {
            throw new InvalidOperationException("Failed to connect loopback UDP benchmark client.");
        }

        _clientHandle = res.Handle;
    }

    [GlobalCleanup]
    public void Cleanup() => Dispose();

    public void Dispose()
    {
        Dispose(disposing: true);
        GC.SuppressFinalize(this);
    }

    protected virtual void Dispose(bool disposing)
    {
        if (disposing)
        {
            _client?.ShutdownAsync().AsTask().GetAwaiter().GetResult();
            _server?.ShutdownAsync().AsTask().GetAwaiter().GetResult();
            _clientCb?.Dispose();
        }
    }

    [Benchmark]
    public void RoundTripUnreliableSequenced32B()
    {
        var w = new PayloadWriter32(1);
        if (_client.TrySend(_clientHandle, 32, ref w, UdpDeliveryMode.UnreliableSequenced) != UdpSendStatus.Sent)
        {
            throw new InvalidOperationException("Send failed.");
        }

        _clientCb.Wait();
    }

    [Benchmark]
    public void RoundTripUnreliable32B()
    {
        var w = new PayloadWriter32(2);
        if (_client.TrySend(_clientHandle, 32, ref w, UdpDeliveryMode.Unreliable) != UdpSendStatus.Sent)
        {
            throw new InvalidOperationException("Send failed.");
        }

        _clientCb.Wait();
    }

    [Benchmark]
    public void RoundTripUnreliableSequenced1024B()
    {
        var w = new PayloadWriter1024(3);
        if (_client.TrySend(_clientHandle, 1_024, ref w, UdpDeliveryMode.UnreliableSequenced) != UdpSendStatus.Sent)
        {
            throw new InvalidOperationException("Send failed.");
        }

        _clientCb.Wait();
    }

    private readonly ref struct PayloadWriter32(int value) : IUdpFrameWriter
    {
        private readonly int _value = value;
        public int Write(scoped Span<byte> destination)
        {
            BinaryPrimitives.WriteInt32LittleEndian(destination, _value);
            return 32;
        }
    }

    private readonly ref struct PayloadWriter1024(int value) : IUdpFrameWriter
    {
        private readonly int _value = value;
        public int Write(scoped Span<byte> destination)
        {
            BinaryPrimitives.WriteInt32LittleEndian(destination, _value);
            return 1_024;
        }
    }

    private sealed class EchoCallback : IUdpTransportCallbacks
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

    private sealed class SignalCallback : IUdpTransportCallbacks, IDisposable
    {
        private readonly ManualResetEventSlim _mre = new(false);
        public void OnConnected(UdpConnectionContext ctx) { }
        public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode)
        {
            lease.Dispose();
            _mre.Set();
        }
        public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason) { }
        public void Wait()
        {
            _mre.Wait();
            _mre.Reset();
        }
        public void Dispose() => _mre.Dispose();
    }
}
