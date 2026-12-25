# `DuneNetworkingUDP` — Implementation & Verification Plan

**Document ID:** `DUNE-UDP-PLAN`  
**Version:** `1.0.0`  
**Companion Spec:** [DUNE-UDP-SPEC.md](../specs/DUNE-UDP-SPEC.md)  
**Target Solution:** `DuneNetworkingUDP.sln`  
**Dependencies:** None (`0` external or cross-repository dependencies)  
**Prerequisite SDK:** `.NET 11` SDK (`net11.0`, C# 15, 64-bit)

---

## 1. Repository Structure

```text
DuneNetworkingUDP/
├── DuneNetworkingUDP.sln
├── Directory.Build.props                # net11.0, v1.0.0, MIT, AllowUnsafeBlocks=false, TreatWarningsAsErrors=true
├── global.json                          # Microsoft.Testing.Platform
├── LICENSE                              # MIT (Abdulrahman Hashem, Dune Game Studio)
├── README.md
├── docs/
│   ├── specs/
│   │   └── DUNE-UDP-SPEC.md
│   └── plans/
│       └── DUNE-UDP-PLAN.md
├── src/
│   └── DuneNetworkingUDP/
│       ├── DuneNetworkingUDP.csproj     # Pure managed net11.0, IsAotCompatible=true, 0 deps
│       ├── UdpNetworkHost.cs
│       ├── Contracts/
│       │   ├── UdpConnectionHandle.cs
│       │   ├── UdpConnectionContext.cs
│       │   ├── UdpFrameLease.cs
│       │   ├── IUdpFrameWriter.cs
│       │   ├── IUdpTransportCallbacks.cs
│       │   ├── UdpDeliveryMode.cs
│       │   ├── UdpSendStatus.cs
│       │   ├── UdpDisconnectReason.cs
│       │   ├── UdpConnectResult.cs
│       │   ├── UdpNetworkHostOptions.cs
│       │   └── UdpListenerOptions.cs
│       ├── Buffers/
│       │   ├── DatagramSlot.cs          # Generation-guarded pinned MTU slice
│       │   └── DatagramSlabPool.cs      # POH 8 MiB super-blocks + cold-path OOM rollback
│       ├── Protocol/
│       │   ├── UdpPacketType.cs
│       │   ├── UdpHeaderCodec.cs        # Fixed 13 B LE header & control payload codecs
│       │   ├── ReplayWindow64.cs        # O(1) 64-bit sliding bitmap + wrap-safe sequenced filter
│       │   ├── StatelessCookieValidator.cs # Zero-alloc rotating HMAC-SHA256 cookies
│       │   └── RecentAcceptRing.cs      # Fixed 64-entry retry deduplication ring
│       ├── Sessions/
│       │   ├── FreeSlotStack.cs
│       │   ├── UdpSessionSlot.cs        # Sequential callback gate, copy-on-migrate SocketAddress, Tag, seq state
│       │   └── UdpSessionTable.cs       # Pre-allocated slots + open-addressed SessionId -> SlotIndex map
│       ├── Endpoints/
│       │   ├── UdpSocketFactory.cs      # Non-blocking config, Windows SIO_UDP_CONNRESET, Linux SO_REUSEPORT
│       │   ├── UdpServerListener.cs     # 1 ReceiveFromAsync loop per socket
│       │   └── UdpClientDialer.cs       # Cookie handshake + retry timer + timeout + cancel
│       └── Timeouts/
│           └── UdpTimeoutReaper.cs      # Single shared timer for IdleTimeout + Heartbeat Ping
├── tests/
│   └── DuneNetworkingUDP.Tests/
│       ├── DuneNetworkingUDP.Tests.csproj
│       ├── Buffers/
│       │   └── DatagramSlabPoolTests.cs
│       ├── Protocol/
│       │   ├── UdpHeaderCodecTests.cs
│       │   ├── ReplayWindow64Tests.cs
│       │   └── StatelessCookieValidatorTests.cs
│       ├── Sessions/
│       │   ├── UdpSessionTableTests.cs
│       │   └── CallbackGateConcurrencyTests.cs
│       └── Integration/
│           ├── UdpLoopbackAndLifecycleTests.cs
│           ├── UdpHandshakeAndMigrationTests.cs
│           ├── UdpSequencingAndReplayTests.cs
│           ├── UdpReaperAndHeartbeatTests.cs
│           ├── UdpReusePortTests.cs
│           └── UdpZeroAllocationGateTests.cs
└── benchmarks/
    └── DuneNetworkingUDP.Benchmarks/
        ├── DuneNetworkingUDP.Benchmarks.csproj
        └── UdpThroughputBenchmarks.cs
```

---

## 2. Phased Implementation Plan

```mermaid
flowchart LR
    P0["Phase 0\nSkeleton & Contracts"] --> P1["Phase 1\nDatagramSlabPool & Protocol"]
    P1 --> P2["Phase 2\nUdpSessionTable & Callback Gate"]
    P2 --> P3["Phase 3\nListener, Dialer, Reaper & Host"]
    P3 --> P4["Phase 4\nChaos, 0-Alloc Gate, NativeAOT & Benchmarks"]
```

### Phase 0 — Solution Skeleton & Self-Contained Contracts
1. Create `DuneNetworkingUDP.sln` with `src/DuneNetworkingUDP`, `tests/DuneNetworkingUDP.Tests`, and `benchmarks/DuneNetworkingUDP.Benchmarks` (using xUnit v3 + `Microsoft.Testing.Platform`, `BenchmarkDotNet 0.16+`).
2. Implement all files in `Contracts/`:
   - `UdpConnectionHandle`, `UdpConnectionContext`, `UdpFrameLease`, `IUdpFrameWriter`, `IUdpTransportCallbacks`, `UdpDeliveryMode`, `UdpSendStatus`, `UdpDisconnectReason`, `UdpConnectResult`, `UdpNetworkHostOptions`, `UdpListenerOptions`.
   - Enforce `Environment.Is64BitProcess`, nullable derived option defaults, and strict parameter validation (`MaxDatagramBytes` in `128..65_507`, `MaxConnections >= 1`, `CookieRotationInterval >= 5 s`, `HandshakeRetryInterval >= 20 ms`).
3. **Exit Gate:** `dotnet build DuneNetworkingUDP.sln -c Release` succeeds with `0` warnings and `0` errors.

### Phase 1 — `Buffers` & `Protocol` Modules (Socket-Free)
1. **`DatagramSlot` & `DatagramSlabPool`:**
   - POH `8 MiB` super-blocks carved into `MaxDatagramBytes` slices.
   - Generation-guarded idempotent `UdpFrameLease.Dispose()` (safe across threads, `DEBUG` double-return detection).
   - Cold-path `try/catch (OutOfMemoryException)` rollback inside `TryAllocateNextSuperBlockLocked()` with `InternalsVisibleTo` deterministic OOM injection hook for testing.
2. **`UdpHeaderCodec`, `ReplayWindow64`, `StatelessCookieValidator` & `RecentAcceptRing`:**
   - Fixed 13 B LE header read/write plus control packet (`Hello`, `CookieChallenge`, `HelloWithCookie`, `Accept`, `Heartbeat`, `Disconnect`) encoders/decoders (`0` allocations).
   - `ReplayWindow64`: independent wrap-safe `TryAcceptSequenced(uint seq)` and 64-bit sliding bitmap `TryAcceptUnreliable(uint seq)`.
   - `StatelessCookieValidator`: zero-alloc `HMACSHA256.TryHashData` + `CryptographicOperations.FixedTimeEquals` with current/previous 30 s bucket validation and rotating 32 B keys.
   - `RecentAcceptRing`: fixed 64-slot ring deduplicating retried `Hello` / `HelloWithCookie` requests.
3. **Exit Gate (`DatagramSlabPoolTests`, `UdpHeaderCodecTests`, `ReplayWindow64Tests`, `StatelessCookieValidatorTests`):**
   - `0 B` steady-state alloc on rent → `UdpFrameLease` → `Dispose`.
   - Deterministic OOM rollback leaves pool counts intact and healthy for subsequent rentals.
   - Sequence rollover across `0xFFFF_FFFE → 0x0000_0005` works for both `Unreliable` and `UnreliableSequenced`; exact duplicates and `> 63`-behind replays dropped.
   - Forged, tampered-IP, tampered-port, and expired cookies rejected; valid current and previous-bucket cookies accepted with `0 B` heap alloc.

### Phase 2 — `Sessions` Module (`UdpSessionSlot`, `UdpSessionTable` & Callback Gate)
1. Implement `FreeSlotStack`, `UdpSessionSlot`, and `UdpSessionTable`:
   - Pre-allocated `UdpSessionSlot[MaxConnections]`, ABA-safe monotonic `uint _generation`.
   - Open-addressed power-of-2 `SessionId → SlotIndex` map with backward-shift deletion (`0 B` lookup/insert/remove).
   - Independent `_unreliableSendSeq` and `_sequencedSendSeq` counters.
   - Lock-free `Volatile.Read` / copy-on-migrate `SocketAddress` + cached `EndPoint`.
   - Per-slot sequential callback gate (`_callbackGate` + `_open` / `_inCallback` / `_pendingDisconnectReason`) supporting re-entrant `Disconnect()` inside `OnConnected` and `OnFrame` without deadlock or nested `OnDisconnected`.
2. **Exit Gate (`UdpSessionTableTests`, `CallbackGateConcurrencyTests`):**
   - Fuzz 200,000 insert/lookup/delete/recycle cycles verifying O(1) lookup, zero probe-chain corruption, stale-generation rejection, and `0 B` lookup allocations.
   - Multi-threaded stress test racing `TryEnterFrame` vs `Disconnect` vs re-entrant `Disconnect` proves strictly sequential, non-overlapping `OnConnected` → `OnFrame*` → `OnDisconnected` (`OnDisconnected` called exactly once per activated session).

### Phase 3 — `Endpoints`, `UdpTimeoutReaper` & `UdpNetworkHost`
1. **`UdpSocketFactory`:**
   - Configures non-blocking `Blocking = false`, `ReceiveBufferSize` / `SendBufferSize`, `DualMode`, optional `DontFragment`, Windows `SIO_UDP_CONNRESET` disable, and Linux `SO_REUSEPORT` (`SOL_SOCKET = 1`, `SO_REUSEPORT = 15`).
2. **`UdpServerListener`:**
   - Binds `1` (or `N` on Linux `SO_REUSEPORT`) sockets; handles ephemeral port `0` cleanly across multiple `SO_REUSEPORT` sockets.
   - Runs strictly **1** persistent `Socket.ReceiveFromAsync(Memory<byte>, SocketFlags.None, SocketAddress, CancellationToken)` loop per bound socket.
   - Reuses current `DatagramSlot` on control/invalid/dropped packets; transfers `DatagramSlot` into `UdpFrameLease` on accepted data frames (dropping gracefully if pool is exhausted/OOM).
   - Handles `Hello` (`>= 128 B`), `HelloWithCookie`, `DataUnreliable`, `DataSequenced`, `Heartbeat` (`Seq=0` → echo `Seq=1`), and `Disconnect`.
3. **`UdpClientDialer`:**
   - Direct `IPEndPoint` zero-DNS path + IP-literal bypass before `Dns.GetHostAddressesAsync` on hostname overload.
   - Retries padded `Hello` / `HelloWithCookie` every `HandshakeRetryInterval` until `Accept` arrives or `connectTimeout` / `CancellationToken` expires; cleans up cleanly on cancel/timeout.
   - Starts the client socket's persistent `ReceiveFromAsync` loop upon `Accept`.
4. **`UdpTimeoutReaper` & `UdpNetworkHost`:**
   - Single shared timer enforcing `IdleTimeout` and sending `Heartbeat` (`Seq = 0`) pings.
   - `TrySend<TWriter>` (`stackalloc` for `<= 2,048 B`, pooled `DatagramSlot` for jumbo MTUs) + raw `ReadOnlySpan<byte>` overload + `Disconnect` + `ShutdownAsync`.
5. **Exit Gate (`UdpLoopbackAndLifecycleTests`, `UdpReaperAndHeartbeatTests`, `UdpReusePortTests`):**
   - Client ↔ server 2-RTT cookie handshake and 1-RTT LAN handshake, bidirectional echo in both modes, re-entrant `Disconnect` from `OnFrame`, graceful `ShutdownAsync`, idle timeout reaping, heartbeat ping/pong keepalive, and Linux `ReusePortSockets = 4` multi-socket test all pass cleanly.

### Phase 4 — Adversarial Chaos, Zero-Allocation Gate, NativeAOT & Benchmarks
1. **`UdpHandshakeAndMigrationTests` & `UdpSequencingAndReplayTests`:**
   - **Anti-amplification & spoof flood:** Send 10,000 undersized `Hello`s (`< 128 B`) and forged `HelloWithCookie`s from raw UDP sockets → verify `0` responses to undersized `Hello`s, `CookieChallenge` strictly `43 B`, and `host.ActiveConnectionCount == 0`.
   - **Retry deduplication:** Replay the same `HelloWithCookie` 5× → verify server re-sends the same `SessionId` and `ActiveConnectionCount == 1`.
   - **Delivery semantics:** Inject reordered and duplicated datagrams via raw UDP socket:
     - `UnreliableSequenced`: older packets dropped, forward-only delivery, rollover across `uint.MaxValue` preserved.
     - `Unreliable`: out-of-order packets within 64-packet window delivered; duplicates and `> 63`-behind replays dropped.
     - Mixing both modes on the same session confirms zero cross-mode sequence interference.
   - **Address migration:** Client binds a second local UDP port mid-session and sends a data packet with the same `SessionId` → server seamlessly migrates `RemoteAddress` and delivers replies to the new port with zero disconnect.
2. **Zero-Allocation Gate (`UdpZeroAllocationGateTests`):**
   - Warm up, then execute **50,000** real loopback UDP round-trips using `IUdpFrameWriter` (`ref struct`) + `UdpFrameLease` (both `UnreliableSequenced` and `Unreliable`) → assert **`0` bytes** steady-state heap allocation and `DatagramSlabPool.FreeCount == AllocatedCount` on teardown.
3. **High-Concurrency Stress Test:**
   - 1,000+ concurrent UDP clients sending active bidirectional datagrams + random disconnects + roaming → `0` leaked slots, `0` exceptions, clean `ShutdownAsync`.
4. **NativeAOT Publish Smoke Gate & BenchmarkDotNet (`UdpThroughputBenchmarks`):**
   - `dotnet publish -c Release -r linux-x64 /p:PublishAot=true /p:TreatWarningsAsErrors=true` succeeds with `0` trim/AOT warnings and native binary completes loopback handshake + echo.
   - BenchmarkDotNet (`0.16+`) baselines for loopback RTT latency, packets/sec (`Unreliable` & `UnreliableSequenced`), and multi-socket `SO_REUSEPORT` scaling (`0 B` allocated).
5. **Exception Standard Audit:**
   - Audit all `catch` blocks across `src/DuneNetworkingUDP/` to verify strict adherence to the Dune Exception Standard (zero hot-path control-flow exceptions).
