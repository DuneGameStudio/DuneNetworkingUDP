# DuneNetworkingUDP

[![Version](https://img.shields.io/badge/version-1.0.0-blue.svg)](#)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![.NET](https://img.shields.io/badge/.NET-11.0-512BD4.svg)](https://dotnet.microsoft.com/)
[![C#](https://img.shields.io/badge/C%23-15-239120.svg)](#)
[![NativeAOT](https://img.shields.io/badge/NativeAOT-compatible-brightgreen.svg)](#)
[![Platform](https://img.shields.io/badge/platform-Linux%20%7C%20Windows%20%7C%20macOS-lightgrey.svg)](#)
[![Unsafe](https://img.shields.io/badge/unsafe-none-success.svg)](#)

A standalone, zero-dependency, zero-copy, zero-steady-state-allocation **unreliable & unreliable-sequenced UDP datagram transport library** for 64-bit `.NET 11`.

## What It Does

`DuneNetworkingUDP` handles low-level UDP sessions and datagram delivery — without the overhead of a custom reliability/retransmission engine:

- Accepting incoming UDP clients and dialing outgoing servers with a built-in stateless anti-amplification handshake (or 1-RTT LAN mode)
- Delivering messages in two fast modes with zero Head-of-Line blocking:
  - **`UdpDeliveryMode.UnreliableSequenced`** — drops stale/out-of-order datagrams in O(1) so live state only moves forward
  - **`UdpDeliveryMode.Unreliable`** — delivers out-of-order datagrams while filtering duplicates and replays with a 64-bit sliding bitmap
- Keeping received payloads in pinned POH memory (`DatagramSlabPool` + `UdpFrameLease`) and writing outbound datagrams directly via `IUdpFrameWriter` (`allows ref struct`) for **zero user-space payload copies** and **`0 B` steady-state allocations**
- Handling peer address migration (`Wi-Fi ↔ 4G/5G`), NAT keepalive heartbeats, single-timer idle reaping, Windows `SIO_UDP_CONNRESET` protection, and optional Linux `SO_REUSEPORT` multi-core receive scaling

It intentionally imposes **no threading model, no packet format, no serialization library, no encryption policy, and no retransmission layer** — bring whatever execution model, dispatcher, or protocol fits your app.

## Key Features

- **100% pure managed C#, 0 dependencies** (`AllowUnsafeBlocks = false`, zero native DLLs, NativeAOT-compatible)
- **Zero-copy inbound handoff:** `UdpFrameLease` is a mutable view over a pinned POH datagram slot that can be decrypted/processed inline or moved across threads
- **Zero-alloc direct sends:** `IUdpFrameWriter` (`allows ref struct`) serializes straight into a stack buffer (for standard MTU sizes) or pinned slot and dispatches via non-blocking `Socket.SendTo(..., SocketAddress)` with `0 B` heap allocations
- **Zero-alloc endpoint handling:** Uses `.NET`'s `SocketAddress` APIs (`ReceiveFromAsync` / `SendTo`) — zero `IPEndPoint` allocations on the hot path
- **Anti-amplification handshake:** Default stateless HMAC-SHA256 cookie challenge allocates `0 B` of server session state until the client proves IP ownership
- **ABA-safe handles & O(1) lookup:** 8-byte `UdpConnectionHandle` + pre-allocated open-addressed `SessionId` table
- **Cross-platform:** Linux, Windows, and macOS (64-bit only)

## Prerequisites

- `.NET 11` SDK (`net11.0`, 64-bit process)

## How to Use

### 1. Implement `IUdpTransportCallbacks`

`OnConnected`, `OnFrame`, and `OnDisconnected` are delivered strictly sequentially per session. Implement optional `TryAuthenticateFrame` (default interface method returning `true`) to authenticate/decrypt inbound payloads in place *before* replay-window state, address migration, or idle timestamps commit. Always call `lease.Dispose()` exactly once — either inline or after passing `UdpFrameLease` to your own thread/queue.

```csharp
using System.Net;
using DuneNetworkingUDP;

sealed class EchoCallbacks : IUdpTransportCallbacks
{
    public UdpNetworkHost? Host { get; set; }

    public void OnConnected(UdpConnectionContext ctx)
    {
        ctx.Tag = DateTime.UtcNow;
    }

    public void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode)
    {
        // lease.Payload is mutable and pinned — process inline or hand off to another thread.
        Host?.TrySend(ctx.Handle, lease.Payload, mode);
        lease.Dispose();
    }

    public void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason)
    {
        // ctx.Tag is still valid here.
    }
}
```

### 2. Start a Server

```csharp
var callbacks = new EchoCallbacks();
await using var host = new UdpNetworkHost(new UdpNetworkHostOptions
{
    MaxConnections = 10_000,
    MaxDatagramBytes = 1_200,                // MTU-safe default (MaxPayloadBytes = 1,187)
    RequireHandshakeCookie = true,           // Stateless anti-amplification (false for 1-RTT LAN)
    AllowAddressMigration = true,            // Server-only roaming across Wi-Fi / cellular NAT
    AllowHeartbeatMigration = false,         // Keep false so unauthenticated 13 B heartbeats cannot migrate
    IdleTimeout = TimeSpan.FromSeconds(15),
    HeartbeatInterval = TimeSpan.FromSeconds(3),
}, callbacks);

callbacks.Host = host;
await using var listener = host.StartListener(new IPEndPoint(IPAddress.IPv6Any, 7778));
Console.WriteLine($"UDP listening on {listener.BoundEndPoint}");
```

### 3. Connect & Send Zero-Copy (`IUdpFrameWriter`)

```csharp
UdpConnectResult result = await host.ConnectAsync(
    new IPEndPoint(IPAddress.Loopback, 7778),
    connectTimeout: TimeSpan.FromSeconds(5));

if (result.IsSuccess)
{
    readonly ref struct RawWriter(ReadOnlySpan<byte> data) : IUdpFrameWriter
    {
        private readonly ReadOnlySpan<byte> _data = data;
        public int Write(scoped Span<byte> destination)
        {
            _data.CopyTo(destination);
            return _data.Length;
        }
    }

    var writer = new RawWriter("tick"u8);
    UdpSendStatus status = host.TrySend(
        result.Handle,
        maxPayloadLength: 4,
        ref writer,
        UdpDeliveryMode.UnreliableSequenced);
}
```

## Build & Test

```bash
dotnet build DuneNetworkingUDP.sln -c Release
dotnet test -c Release
```

## Performance Notes (`.NET 11`, Linux Loopback, Ryzen 5 3600)

- **`0 B`** steady-state heap allocations per datagram (verified in BenchmarkDotNet and 50,000-round-trip `Release` & `Debug` zero-allocation gates)
- **`~18.5 µs`** mean loopback round-trip (`UnreliableSequenced`, `32 B` payload)
- NativeAOT (`linux-x64`) verified with **`0`** trim/AOT warnings

## Documentation

- [Tuning Guide](docs/TUNING-GUIDE.md)
- [Architectural & Functional Specification](docs/specs/DUNE-UDP-SPEC.md)
- [Implementation & Verification Plan](docs/plans/DUNE-UDP-PLAN.md)

## License

Licensed under the [MIT License](LICENSE) — free to use, modify, and distribute (including commercially) as long as the copyright notice (`Abdulrahman Hashem, Dune Game Studio`) and license text are included.
