# `DuneNetworkingUDP` — Architectural & Functional Specification

**Document ID:** `DUNE-UDP-SPEC`  
**Version:** `1.0.0`  
**Target Framework:** `net11.0` (C# 15, 64-bit only, NativeAOT-compatible)  
**Dependencies:** None (`0` external or cross-repository dependencies)  
**Scope:** Standalone Zero-Copy Unreliable & Unreliable-Sequenced UDP Datagram Transport

---

## 1. Purpose, Core Principles & Scope Boundary

`DuneNetworkingUDP` is a standalone, pure-managed, zero-steady-state-allocation UDP datagram transport for 64-bit `.NET 11`. It is designed for latency-sensitive real-time workloads (player movement, aim inputs, state snapshots, voice, telemetry) where **dropping stale packets beats Head-of-Line blocking**.

### 1.1 Engineering Invariants

1. **64-Bit Pure Managed `.NET 11` (`AllowUnsafeBlocks = false`, `IsAotCompatible = true`):**
   - Zero external NuGet packages, zero native libraries, zero unsafe blocks.
   - Fails fast at host construction if `!Environment.Is64BitProcess`.
2. **Zero Steady-State Heap Allocations (`0 B / datagram`):**
   - Inbound receive uses one persistent `Socket.ReceiveFromAsync(Memory<byte>, SocketFlags.None, SocketAddress, CancellationToken)` loop per bound socket, reusing `.NET`'s cached internal `AwaitableSocketAsyncEventArgs` and a single reusable `SocketAddress` per loop (`0` `IPEndPoint` allocations, `0` `Task` allocations).
   - Inbound payloads live in pre-allocated POH `DatagramSlabPool` slices (`8 MiB` super-blocks) handed out as mutable `UdpFrameLease` values. Control, invalid, spoofed, and dropped packets reuse the loop's current `DatagramSlot` directly without touching the pool.
   - Outbound sends serialize directly into a `stackalloc` buffer (for `MaxDatagramBytes <= 2,048 B`, or a pooled `DatagramSlot` for larger jumbo MTUs) and invoke `IUdpFrameWriter.Write` + sequence stamping + non-blocking `Socket.SendTo(ReadOnlySpan<byte>, SocketFlags.None, SocketAddress)` under a lightweight per-session send lock (`_sendOrderLock`, `0 B` allocated, `0` global send lock) so concurrent senders on the same handle preserve exact payload serialization order relative to wire sequence order.
   - Sessions live in a pre-allocated `UdpSessionSlot[]` table indexed by an open-addressed power-of-2 `SessionId → SlotIndex` hash map (`0` `Dictionary` node churn).
3. **Zero User-Space Payload Copies:**
   - Inbound: `ReceiveFromAsync` writes straight from the OS socket into a pinned POH `DatagramSlot`; `UdpFrameLease.Payload` exposes the mutable payload slice past the 13-byte header in-place.
   - Outbound: `TrySend<TWriter>` writes the 13-byte header and hands `IUdpFrameWriter.Write(scoped Span<byte>)` the payload slice directly, then invokes `Socket.SendTo` straight on that span.
4. **Anti-Amplification & Abuse Protection:**
   - Default stateless 2-RTT HMAC-SHA256 cookie handshake allocates **`0` bytes** of server session state before the client echoes a valid time-bound cookie.
   - `Hello` packets are padded to `>= 128 B` and `CookieChallenge` replies are `43 B` (`< 0.34×` amplification factor — server never amplifies traffic).
   - `ReplayWindow64` drops duplicate and stale/replayed datagrams in O(1).
   - Windows `SIO_UDP_CONNRESET` (`0x9800000C`) is disabled on socket creation so an ICMP Port Unreachable from one dead client can never abort the shared listener socket for all other peers.
5. **The Dune Exception Standard:**
   - Zero `try/catch` for internal control flow on hot receive/send paths.
   - Isolated cold-path boundary adapters strictly for:
     - `GC.AllocateUninitializedArray` (`OutOfMemoryException` rollback in `DatagramSlabPool`),
     - Non-blocking `Socket.SendTo` (`SocketError.WouldBlock` → `UdpSendStatus.BufferFull`, `ObjectDisposedException` / `SocketException` → `UdpSendStatus.Closed`),
     - `ReceiveFromAsync` transient socket errors (`ConnectionReset`, `MessageSize`, `Interrupted`) and shutdown cancellation (`OperationCanceledException` / `ObjectDisposedException`),
     - `Dns.GetHostAddressesAsync` on hostname dials (`SocketException` / `OperationCanceledException`).

### 1.2 Scope Boundary

| Owned by `DuneNetworkingUDP` | Out of Scope (Bring Your Own) |
| :--- | :--- |
| UDP socket management, `ReceiveFromAsync` loops, optional Linux `SO_REUSEPORT` | Threading model, worker pools, dispatchers, or game-loop queues |
| Stateless HMAC-SHA256 cookie handshake, session table, NAT ping/pong heartbeats | Reliable delivery, ACKs, retransmission queues, congestion control, or fragmentation `> MTU` |
| Fixed-MTU POH `DatagramSlabPool`, `UdpFrameLease`, and `IUdpFrameWriter` send seam | Packet schemas, packet IDs, and application serialization |
| `UnreliableSequenced` (drop stale) & `Unreliable` (64-bit replay bitmap) filtering | Application payload encryption / authentication *(payload `Span<byte>` is mutable for in-place AEAD)* |
| Peer address migration (`Wi-Fi ↔ 4G/5G`) & single-timer idle reaping | Automatic reconnection loops or multi-transport routing |

---

## 2. Public API Contracts (`namespace DuneNetworkingUDP`)

All contract types are self-contained inside `DuneNetworkingUDP` and prefixed with `Udp` so consumers can import `DuneNetworkingUDP` alongside other networking namespaces with zero identifier ambiguity (`CS0104`).

### 2.1 Core Types

```csharp
[StructLayout(LayoutKind.Sequential, Size = 8)]
public readonly record struct UdpConnectionHandle(int SlotIndex, uint Generation)
{
    public static UdpConnectionHandle Invalid => default;
    public bool IsValid => Generation != 0;
}

public enum UdpDeliveryMode : byte
{
    /// <summary>Out-of-order delivery permitted; exact duplicates and stale replays (&gt;63 behind) are dropped.</summary>
    Unreliable = 0,

    /// <summary>Strictly forward-moving delivery; any datagram older than or equal to the newest received sequence is dropped.</summary>
    UnreliableSequenced = 1,
}

public enum UdpSendStatus : byte
{
    Sent = 0,
    Closed = 1,
    BufferFull = 2,
    InvalidLength = 3,
    TooLarge = 4,
    InvalidWriterLength = 5,
}

public enum UdpDisconnectReason : byte
{
    None = 0,
    RemoteClosed = 1,
    LocalDisconnect = 2,
    TransportError = 3,
    ProtocolError = 4,
    IdleTimeout = 5,
    HostShutdown = 6,
}

public readonly record struct UdpConnectResult(
    UdpConnectionHandle Handle,
    SocketError SocketError,
    bool TimedOut = false,
    bool CapacityExceeded = false)
{
    public bool IsSuccess => Handle.IsValid;
}
```

### 2.2 `UdpFrameLease`, `IUdpFrameWriter`, `UdpConnectionContext` & `IUdpTransportCallbacks`

```csharp
public struct UdpFrameLease : IDisposable
{
    public readonly int Length { get; }
    public readonly bool IsEmpty { get; }
    public readonly Span<byte> Payload { get; }
    public void Dispose(); // Idempotent; safe to call from any thread
}

public interface IUdpFrameWriter
{
    /// <summary>
    /// Writes payload bytes directly into the outbound datagram slice.
    /// Must perform fast in-memory serialization only (no blocking I/O).
    /// Returns actual bytes written in [1 .. destination.Length], or &lt;= 0 to abort without sending.
    /// </summary>
    int Write(scoped Span<byte> destination);
}

public readonly struct UdpConnectionContext
{
    public UdpConnectionHandle Handle { get; }
    public EndPoint? RemoteEndPoint { get; } // Cached on connect/migration; 0 alloc on OnFrame
    public object? Tag { get; set; }         // O(1) generation-checked slot tag
}

public interface IUdpTransportCallbacks
{
    void OnConnected(UdpConnectionContext ctx);
    bool TryAuthenticateFrame(UdpConnectionContext ctx, Span<byte> payload, UdpDeliveryMode mode, out int authenticatedLength)
    {
        authenticatedLength = payload.Length;
        return true;
    }
    void OnFrame(UdpConnectionContext ctx, UdpFrameLease lease, UdpDeliveryMode mode);
    void OnDisconnected(UdpConnectionContext ctx, UdpDisconnectReason reason);
}
```

### 2.3 `UdpNetworkHost` & `UdpServerListener`

```csharp
public sealed class UdpNetworkHost : IAsyncDisposable
{
    public UdpNetworkHost(UdpNetworkHostOptions options, IUdpTransportCallbacks callbacks);

    public int ActiveConnectionCount { get; }
    public int MaxPayloadBytes { get; }
    public long PoolExhaustedDrops { get; }

    public UdpServerListener StartListener(IPEndPoint bindEndPoint, UdpListenerOptions? listenerOptions = null);

    public ValueTask<UdpConnectResult> ConnectAsync(
        IPEndPoint remoteEndPoint,
        TimeSpan connectTimeout,
        CancellationToken cancellationToken = default);

    public ValueTask<UdpConnectResult> ConnectAsync(
        string host,
        int port,
        TimeSpan connectTimeout,
        CancellationToken cancellationToken = default);

    public UdpSendStatus TrySend<TWriter>(
        UdpConnectionHandle handle,
        int maxPayloadLength,
        ref TWriter writer,
        UdpDeliveryMode mode = UdpDeliveryMode.UnreliableSequenced)
        where TWriter : IUdpFrameWriter, allows ref struct;

    public UdpSendStatus TrySend(
        UdpConnectionHandle handle,
        ReadOnlySpan<byte> payload,
        UdpDeliveryMode mode = UdpDeliveryMode.UnreliableSequenced);

    public bool TryGetTag(UdpConnectionHandle handle, out object? tag);
    public bool TrySetTag(UdpConnectionHandle handle, object? tag);
    public int GetNegotiatedMaxPayload(UdpConnectionHandle handle);

    public void Disconnect(
        UdpConnectionHandle handle,
        UdpDisconnectReason reason = UdpDisconnectReason.LocalDisconnect);

    public ValueTask ShutdownAsync();
    public ValueTask DisposeAsync();
}

public sealed class UdpServerListener : IAsyncDisposable
{
    public IPEndPoint BoundEndPoint { get; }
    public int SocketCount { get; }
    public ValueTask StopAsync();
    public ValueTask DisposeAsync();
}
```

---

## 3. Wire Protocol (Fixed 13-Byte Little-Endian Header)

Every UDP datagram stays within `MaxDatagramBytes` (default **`1,200 B`**, safe across Ethernet `1,500`, PPPoE `1,492`, and IPv6/VPN/mobile `1,280` without IP fragmentation). `MaxPayloadBytes = MaxDatagramBytes - 13` (default **`1,187 B`**).

```text
 0              1                       9              13
+--------------+-----------------------+---------------+------------------------+
| Type (1 B)   | SessionId (8 B LE)    | Seq (4 B LE)  | Payload (0 .. MaxPay)  |
+--------------+-----------------------+---------------+------------------------+
```

| `Type` | Name | Direction | Total Size | Payload & Semantics |
| :---: | :--- | :---: | :---: | :--- |
| `0x01` | `Hello` | Client → Server | `>= 128 B` | `[ClientNonce: 8 B][ProtocolVersion: 1 B (0x01)][ClientMaxPayload: 2 B LE][ZeroPad >= 104 B]`. `SessionId = 0`, `Seq = 0`. Server silently drops `< 128 B` or unsupported version. |
| `0x02` | `CookieChallenge` | Server → Client | `43 B` | `[ClientNonce: 8 B][TimeBucket: 4 B LE][NegotiatedMaxPayload: 2 B LE][HmacTag: 16 B]`. Strictly `< 128 B` (`< 0.34×` amplification). Stateless — `0 B` server session memory allocated. |
| `0x03` | `HelloWithCookie` | Client → Server | `43 B` | Exact echo of `CookieChallenge` payload. Verified statelessly in constant time against current or previous 30-second time bucket. |
| `0x04` | `Accept` | Server → Client | `23 B` | Header carries newly assigned random non-zero 64-bit `SessionId`. Payload: `[ClientNonce: 8 B][NegotiatedMaxPayload: 2 B LE]`. |
| `0x05` | `DataUnreliable` | Both | `14 .. MaxDgram` | User payload `[1 .. NegotiatedMaxPayload]`. `Seq` comes from the session's dedicated `Unreliable` 32-bit sequence counter; filtered by `ReplayWindow64`. |
| `0x06` | `DataSequenced` | Both | `14 .. MaxDgram` | User payload `[1 .. NegotiatedMaxPayload]`. `Seq` comes from the session's dedicated `Sequenced` 32-bit sequence counter; dropped if `unchecked((int)(seq - highestSeq)) <= 0`. |
| `0x07` | `Heartbeat` | Both | `13 B` | Empty payload. `Seq = 0` = Ping (refreshes `LastRecvTicks` and receiver echoes `Heartbeat` with `Seq = 1`); `Seq = 1` = Pong (refreshes `LastRecvTicks` only — never re-echoed). |
| `0x08` | `Disconnect` | Both | `14 B` | `[Reason: 1 B]`. Best-effort close notification (sent up to `2×` on `Disconnect()`). Only honored for an active `SessionId` matching the session's current peer address (never migrates on `Disconnect`). |

### 3.1 Handshake Details

- **2-RTT Stateless Cookie Mode (`RequireHandshakeCookie = true`, default):**
  1. Client sends `0x01 Hello` (`>= 128 B`) every `HandshakeRetryInterval` (default `250 ms`).
  2. Server computes `HMAC-SHA256(secret, RemoteAddressBytes || TimeBucket || ClientNonce || NegotiatedMaxPayload)` into a `stackalloc byte[32]` (`0 B` alloc), truncates to 16 B, and replies with `0x02 CookieChallenge` (`43 B`).
  3. Client switches its retry payload to `0x03 HelloWithCookie` (`43 B`).
  4. Server validates `TimeBucket ∈ {current, current - 1}` and compares the 16-byte tag with `CryptographicOperations.FixedTimeEquals`.
  5. **Idempotent Retry Deduplication:** If `0x04 Accept` was dropped on the wire and the client retries `HelloWithCookie`, the server checks a fixed-capacity 4-way set-associative accept cache (`RecentAcceptRing`, clamped to `256..4,096` entries scaling with `MaxConnections`) keyed by `(RemoteAddressBytes, ClientNonce)` in O(1) and re-sends `0x04 Accept` with the existing `SessionId` rather than allocating a duplicate slot.
  6. Otherwise the server generates a cryptographically random non-zero 64-bit `SessionId` (`RandomNumberGenerator.Fill` into `stackalloc byte[8]`), activates a `UdpSessionSlot`, fires `OnConnected`, and sends `0x04 Accept`.
  7. **Capacity Handling:** If all `MaxConnections` slots are occupied, the server drops `HelloWithCookie` (or optionally rejects) and the client times out cleanly with `TimedOut = true` / `CapacityExceeded`.
- **1-RTT Fast LAN Mode (`RequireHandshakeCookie = false`):**
  - Server skips `CookieChallenge` and responds directly to `0x01 Hello` with `0x04 Accept` (still deduplicated via the recent-accept ring).
- **Negotiated MTU Ceiling:**
  - `NegotiatedMaxPayload = Math.Min(clientRequestedMaxPayload, serverHost.MaxPayloadBytes)`.
  - Both sides enforce `payloadLength <= slot.NegotiatedMaxPayload` on both outbound `TrySend` (returning `UdpSendStatus.TooLarge`) and inbound `TryDeliverFrame` (dropping oversized payloads silently).

---

## 4. Internal Architecture & Concurrency Model

```mermaid
flowchart TD
    Host["UdpNetworkHost"]
    Listener["UdpServerListener\n1 ReceiveFromAsync loop per socket\n+ optional Linux SO_REUSEPORT"]
    Dialer["UdpClientDialer\nCookie handshake + retry timer + timeout"]
    Cookie["StatelessCookieValidator\nRotating HMAC-SHA256 (0 B alloc)"]
    Sessions["UdpSessionTable & UdpSessionSlot\nOpen-addressed SessionId map\nPer-slot sequential callback gate\nIndependent Unreliable + Sequenced seq spaces"]
    Buffers["DatagramSlabPool & DatagramSlot\nPOH 8 MiB super-blocks -> fixed MTU slices\nCold-path OOM rollback"]
    Reaper["UdpTimeoutReaper\nSingle shared timer: IdleTimeout + Heartbeat Ping"]

    Host --> Listener
    Host --> Dialer
    Host --> Reaper
    Listener --> Cookie
    Listener --> Sessions
    Listener --> Buffers
    Dialer --> Sessions
    Dialer --> Buffers
    Reaper --> Sessions
```

### 4.1 `DatagramSlabPool` & `DatagramSlot`
- Allocates `8 MiB` POH super-blocks via `GC.AllocateUninitializedArray<byte>(superBlockBytes, pinned: true)` carved into fixed `MaxDatagramBytes` slices (e.g., `6,990` slots per `8 MiB` block at `1,200 B`).
- `DatagramSlot` holds `(byte[] buffer, int offset, int length, DatagramSlabPool pool)` and an atomic `_generation` token so `UdpFrameLease.Dispose()` is idempotent, thread-safe, and catches double-release in `DEBUG`.
- **Cold-Path OOM Guard:** `TryAllocateNextSuperBlockLocked()` isolates `GC.AllocateUninitializedArray` inside a `try/catch (OutOfMemoryException)` block, rolls back counters cleanly, and returns `false`.
- **Zero-Overhead Pool Behavior:**
  - Each receive loop keeps one active `DatagramSlot`.
  - Control packets (`Hello`, `CookieChallenge`, `HelloWithCookie`, `Accept`, `Heartbeat`, `Disconnect`), malformed packets, unknown `SessionId`s, and sequence/replay drops **immediately reuse that same `DatagramSlot`** — zero pool push/pop operations!
  - Only valid accepted data frames transfer the `DatagramSlot` into `UdpFrameLease` and rent a replacement slot; if `DatagramSlabPool` is at `MaxDatagramSlots` or OOM, the datagram is dropped cleanly and the loop reuses its current `DatagramSlot` without crashing or stalling live sessions.

### 4.2 `UdpSessionTable` & `UdpSessionSlot`
- Pre-allocated `UdpSessionSlot[MaxConnections]` + `FreeSlotStack` + ABA-safe monotonic `uint _generation` (never `0`).
- **Open-Addressed Power-of-2 `SessionId → SlotIndex` Map:**
  - Capacity `= BitOperations.RoundUpToPowerOf2((uint)(MaxConnections * 2))`, Fibonacci/Wyhash mixing on `ulong SessionId`, linear probing with backward-shift deletion.
  - Guarded by a short `Lock` (or lock-striped / reader-lock) with **`0 B` allocations** on insert, lookup, and remove.
- **Independent Sequence Spaces (Per Slot):**
  - `uint _unreliableSendSeq` (incremented atomically via `Interlocked.Increment`) ↔ `ReplayWindow64` (`uint _replayHead`, `ulong _replayBitmap`, `bool _hasUnreliable`).
  - `uint _sequencedSendSeq` (incremented atomically via `Interlocked.Increment`) ↔ `uint _highestSequencedRecv`, `bool _hasSequenced`.
  - Wrap-around safety: both use signed 32-bit modular difference `unchecked((int)(seq - head))` so rollover across `0xFFFF_FFFF → 0x0000_0000` works seamlessly.
- **Lock-Free `SocketAddress` + Copy-on-Migrate Roaming:**
  - `UdpSessionSlot` stores `_remoteAddress` and `_boundSocket` published via `Volatile.Write`.
  - Steady-state receives compare `recvAddr.Buffer.Span[..recvAddr.Size]` against `_remoteAddress.Buffer.Span[.._remoteAddress.Size]` with `0 B` allocation.
  - Address migration is **server-only** (client sessions stay pinned to their dialed endpoint). When `AllowAddressMigration == true` and a valid `Data*` (passing `NegotiatedMaxPayload`, `ReplayWindow64` on a local copy, and `TryAuthenticateFrame` checks) arrives from a new `(IP, port)`, the slot allocates one new `SocketAddress` copy (cold path), updates `_cachedRemoteEndPoint`, updates `_boundSocket` if the packet landed on another `SO_REUSEPORT` socket, and publishes via `Volatile.Write`.
  - Unauthenticated `Heartbeat` packets (`13 B`, `Seq ∈ {0, 1}`) do **not** migrate by default (`AllowHeartbeatMigration = false`).
  - *Security note:* Unauthenticated UDP address migration relies on secrecy of the 64-bit `SessionId` and monotonic sequence/replay filtering. Implement `IUdpTransportCallbacks.TryAuthenticateFrame` to authenticate/decrypt payloads in place before replay-window, migration, or idle-timeout state commits — or set `AllowAddressMigration = false` when strict source-IP pinning is required. `Disconnect` (`0x08`) never migrates and always requires the current peer address.

### 4.3 Sequential Per-Connection Callback Gate (Safe Across Multi-Socket & Re-Entrancy)
Unlike TCP (where one socket belongs to one connection), a UDP server can receive packets from the same session on different threads (during address migration or multi-socket dispatch), and `Disconnect()` or `UdpTimeoutReaper` can trigger from any thread.

Each `UdpSessionSlot` enforces **strictly sequential, non-nested** delivery (`OnConnected` → `OnFrame*` → `OnDisconnected`) via:
1. Per-slot `Lock _callbackGate` (two distinct sessions **never** contend).
2. Per-slot atomic state (`_open`, `_inCallback`, `_pendingDisconnectReason`):
   - **Entering a callback (`OnConnected` or `OnFrame`):** acquires `_callbackGate`, checks `generation` & `_open`, sets `_inCallback = 1`, invokes user callback, then checks if `_open` was cleared during the callback (e.g., re-entrant `host.Disconnect(ctx.Handle)` or concurrent external `Disconnect` / reaper!). If cleared, runs `OnDisconnected(ctx, _pendingDisconnectReason)` *after* `OnConnected`/`OnFrame` returns, clears `_inCallback`, releases `_callbackGate`, and recycles the slot!
   - **External `Disconnect(handle, reason)`:** atomically clears `_open` (first writer records `_pendingDisconnectReason`), removes `SessionId` from `UdpSessionTable`, sends best-effort `0x08 Disconnect` (up to `2×`), and attempts to acquire `_callbackGate`:
     - If `_inCallback == 0` (not inside a callback): invokes `OnDisconnected(ctx, reason)` and recycles the slot cleanly.
     - If `_inCallback == 1` (either re-entrant on the same thread or active on a receive thread): returns immediately; the active callback's exit path executes `OnDisconnected` as soon as the current callback finishes!
   - **`TrySend` Independence:** `TrySend` NEVER acquires `_callbackGate`, so calling `host.TrySend` from inside `OnConnected`/`OnFrame` or from any external thread is 100% deadlock-free and full-duplex.

### 4.4 Socket I/O Mechanics (`ReceiveFromAsync` & Non-Blocking `SendTo`)
- **Dual-Mode & IPv4-Mapped IPv6:** If bound to `IPAddress.IPv6Any`, sets `DualMode = true` and allocates `SocketAddress(AddressFamily.InterNetworkV6)` so both IPv4 and IPv6 peers work cleanly.
- **Windows `SIO_UDP_CONNRESET` Protection:** On Windows (`OperatingSystem.IsWindows()`), executes `socket.IOControl((IOControlCode)(-1744830452), [0, 0, 0, 0], null)` immediately after socket creation.
- **Optional Linux `SO_REUSEPORT`:** When `OperatingSystem.IsLinux()` and `ReusePortSockets > 1`, binds `N` UDP sockets to the same port (`Socket.SetRawSocketOption(SOL_SOCKET=1, SO_REUSEPORT=15, [1,0,0,0])`). When `bindEndPoint.Port == 0`, binds socket #0 first to obtain the OS-assigned ephemeral port, then binds sockets `#1..#(N-1)` to that concrete port. On non-Linux OSes, `ReusePortSockets` safely clamps to `1`.
- **Receive Loop (1 per Bound Socket):**
  - Runs an async `Task` loop calling `await socket.ReceiveFromAsync(slot.Memory, SocketFlags.None, recvAddress, ct)`.
  - Because there is strictly **1** active `ReceiveFromAsync` per `Socket`, `.NET`'s single cached `AwaitableSocketAsyncEventArgs` per `Socket` is reused indefinitely with **`0 B` heap allocation** per datagram.
- **Outbound Send (`TrySend`):**
  - All UDP sockets are configured with `Blocking = false` and large kernel buffers (`SocketSendBufferBytes` / `SocketReceiveBufferBytes`, default `1 MiB`).
  - Validates `handle` (generation + open), `maxPayloadLength` (`1 .. slot.NegotiatedMaxPayload`), and grabs `Socket` + `SocketAddress`.
  - Allocates the datagram frame on the stack (`stackalloc byte[13 + maxPayloadLength]`) when `13 + maxPayloadLength <= 2,048`, or rents a `DatagramSlot` from `DatagramSlabPool` when `> 2,048` (always returned in `finally`).
  - Under the slot's per-session `_sendOrderLock`, re-verifies generation/liveness, calls `writer.Write(datagram[13..])` (aborting with `UdpSendStatus.InvalidWriterLength` if `written < 1 || written > maxPayloadLength`), stamps the 13-byte header (`Type`, `SessionId`, session-ordered `Seq`), and invokes non-blocking `socket.SendTo(datagram[..(13 + written)], SocketFlags.None, remoteAddr)`.
  - Returns `UdpSendStatus.Sent` (or `BufferFull` on `SocketError.WouldBlock`, `Closed` on disposed/transport fault).

### 4.5 `UdpTimeoutReaper`
- Single shared `System.Threading.Timer` firing every `ReaperInterval` (default `500 ms`; disabled if `TimeSpan.Zero`), guarded by single-flight `_scanning`.
- Walks `UdpSessionSlot[]` lock-free using monotonic `Environment.TickCount64` (`now - deadline >= 0`):
  - If `IdleTimeout > TimeSpan.Zero` and `now - lastRecvTicks >= idleTimeoutMs`: calls `Disconnect(handle, UdpDisconnectReason.IdleTimeout)`.
  - Else if `HeartbeatInterval > TimeSpan.Zero` and `now - lastSendTicks >= heartbeatMs`: sends a `13 B` `Heartbeat (0x07, Seq = 0)` ping directly to keep NAT pinholes open and elicit a pong (`Seq = 1`) from the peer.

---

## 5. Configuration (`UdpNetworkHostOptions` & `UdpListenerOptions`)

### `UdpNetworkHostOptions`

| Option | Default | Constraints / Notes |
| :--- | :--- | :--- |
| `MaxConnections` | `4,096` | `>= 1`; pre-allocated session slots |
| `MaxDatagramBytes` | `1,200` | `128 .. 65,507`; `MaxPayloadBytes = MaxDatagramBytes - 13` (`1,187` default) |
| `PreAllocatedDatagramSlots` | `min(256, MaxDatagramSlots)` | Nullable derived default; pre-warmed pinned MTU slices |
| `MaxDatagramSlots` | `max(32, MaxConnections * 4)` | Nullable derived default; hard cap on in-flight pooled receive slots (`>= 16`) |
| `RequireHandshakeCookie` | `true` | Stateless HMAC-SHA256 anti-amplification (`false` = fast 1-RTT LAN mode) |
| `CookieRotationInterval` | `30 s` | Time-bucket width for stateless HMAC cookie validation (`>= 5 s`) |
| `AllowAddressMigration` | `true` | Server-only roaming IP/port updates for active `SessionId` on authenticated `Data*` packets (clients remain pinned) |
| `AllowHeartbeatMigration` | `false` | When `true`, allows unauthenticated 13 B `Heartbeat` packets to migrate server sessions |
| `OnDatagramPoolExhausted` | `null` | Optional callback invoked when an inbound `Data*` datagram is dropped due to `DatagramSlabPool` exhaustion |
| `HandshakeRetryInterval` | `250 ms` | Client `Hello` / `HelloWithCookie` retry cadence (`>= 20 ms`); resets stale `cookiePacket` to `Hello` after 3 consecutive retries without `Accept` |
| `ReaperInterval` | `500 ms` | Shared timer interval (`0 .. uint.MaxValue - 1` ms; `TimeSpan.Zero` disables reaping & heartbeats) |
| `IdleTimeout` | `15 s` | Disconnects silent peers (`TimeSpan.Zero` disables) |
| `HeartbeatInterval` | `3 s` | Automatic ping cadence (`TimeSpan.Zero` disables) |
| `SocketReceiveBufferBytes` | `1,048,576` (`1 MiB`) | OS `SO_RCVBUF` for server and client UDP sockets |
| `SocketSendBufferBytes` | `1,048,576` (`1 MiB`) | OS `SO_SNDBUF` for server and client UDP sockets |
| `DontFragment` | `false` | Optional IPv4-only DF bit (`Socket.DontFragment`) for Path MTU enforcement (ignored on IPv6 sockets, including dual-mode `IPv6Any` listeners) |

### `UdpListenerOptions`

| Option | Default | Constraints / Notes |
| :--- | :--- | :--- |
| `ReusePortSockets` | `1` | `>= 1`; on Linux, binds `N` `SO_REUSEPORT` sockets (`1` receive loop each) for multi-core receive scaling. Clamps to `1` on Windows/macOS. |
| `DualMode` | `true` (when binding `IPv6Any`) | Allows a single IPv6 listener to serve both IPv4 and IPv6 clients |
