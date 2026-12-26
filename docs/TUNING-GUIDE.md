# `DuneNetworkingUDP` Tuning Guide

A practical handbook for choosing `UdpNetworkHostOptions`, `UdpListenerOptions`, and `UdpDeliveryMode` settings based on your workload. Every choice trades off **MTU fragmentation safety**, **jitter/loss tolerance**, **RAM per session**, **multi-core receive throughput**, and **NAT keepalive overhead**.

## Scenario Matrix

| Option | Competitive FPS / Action Arena | MMO Movement & Combat | Real-Time Voice / Telemetry | Trusted 1-RTT LAN / Cluster |
| :--- | :--- | :--- | :--- | :--- |
| **`UdpDeliveryMode`** | `UnreliableSequenced` *(snapshots/aim)*; `Unreliable` *(independent events)* | `UnreliableSequenced` *(entity transforms)* | `Unreliable` *(audio frames with own jitter buffer)* or `UnreliableSequenced` | `UnreliableSequenced` or `Unreliable` |
| **`MaxDatagramBytes`** | `1,200` *(MTU-safe; `1,187 B` payload)* | `1,200` | `512`–`1,200` | `1,200`–`1,472` *(or up to `8,000` on jumbo LAN)* |
| **`DontFragment`** | `true` *(IPv4-only; ignored on IPv6/dual-mode)* | `true` or `false` | `false` | `false` |
| **`RequireHandshakeCookie`** | `true` *(anti-amplification on public internet)* | `true` | `true` | `false` *(fast 1-RTT LAN connect)* |
| **`AllowAddressMigration`** *(server-only)* | `true` *(seamless Wi-Fi ↔ 4G/5G roaming)* | `true` | `true` | `false` *(pin static LAN endpoints)* |
| **`AllowHeartbeatMigration`** *(server-only)* | `false` *(unauthenticated heartbeats never migrate)* | `false` | `false` | `false` |
| **`ReusePortSockets`** *(Linux)* | `Math.Clamp(cores, 2, 8)` | `Math.Clamp(cores, 2, 8)` | `2`–`4` | `2`–`4` |
| **`IdleTimeout`** | `10`–`15 s` | `15`–`30 s` | `10`–`15 s` | `10`–`30 s` *(or `Zero`)* |
| **`HeartbeatInterval`** | `2`–`3 s` *(keeps mobile NAT pinholes open)* | `3`–`5 s` | `3 s` | `5 s` *(or `Zero`)* |
| **`ReaperInterval`** | `250`–`500 ms` | `500 ms` | `500 ms` | `500 ms`–`1 s` |
| **`SocketReceiveBufferBytes` / `SocketSendBufferBytes`** | `1`–`4 MiB` *(server)*; `256 KiB`–`1 MiB` *(client)* | `2`–`8 MiB` *(server)* | `1`–`2 MiB` | `1`–`4 MiB` |
| **`MaxDatagramSlots`** | Default `max(32, MaxConnections * 4)` | Default or `MaxConnections * 4` | Default | Default |

## Why These Numbers Matter

### 1. Stay Inside Path MTU (`MaxDatagramBytes = 1,200` Default)
- Standard Ethernet MTU is `1,500 B`, PPPoE is `1,492 B`, and IPv6/VPN/mobile LTE/5G minimum MTU is `1,280 B`.
- After IPv6 (`40 B`) + UDP (`8 B`) + optional tunnel/VPN overhead (`~32 B`), **`1,200 B`** UDP datagrams (`1,187 B` user payload after `DuneNetworkingUDP`'s 13-byte header) travel across the global internet with **zero IP fragmentation**.
- **Never fragment UDP over the public internet:** If a datagram fragments into 2 IP packets, losing *either* fragment drops the entire datagram (doubling effective packet loss) and many home/carrier NATs drop non-initial UDP fragments outright.
- Set `DontFragment = true` on IPv4-only sockets (`AddressFamily.InterNetwork`) if you want oversized datagrams to fail immediately (`UdpSendStatus.TooLarge`) rather than silently fragmenting. Note that `DontFragment` is ignored on IPv6 sockets — including dual-mode `IPAddress.IPv6Any` listeners.

### 2. Picking `UnreliableSequenced` vs `Unreliable`
- **`UdpDeliveryMode.UnreliableSequenced` (default):** Strictly forward-moving. If packet `#42` arrives before `#41`, `#41` is dropped in O(1) before touching your callback. Ideal for **player inputs, world snapshots, positions, aim angles, and health/HUD updates** where stale data is worse than useless.
- **`UdpDeliveryMode.Unreliable`:** Permits out-of-order delivery while dropping exact duplicates and stale replays (`> 63` behind head) via a 64-bit sliding bitmap. Ideal for **independent fire-and-forget events, voice frames with an upper-layer jitter buffer, or telemetry** where an out-of-order packet arriving 10 ms late is still valuable.
- Both modes maintain **independent 32-bit sequence counters** per session — you can freely mix `UnreliableSequenced` snapshots and `Unreliable` events on the exact same session handle.

### 3. Anti-Amplification Handshake (`RequireHandshakeCookie`)
- Keep `RequireHandshakeCookie = true` (default) on any internet-facing server. Clients send a `>= 128 B` `Hello` and receive a `43 B` stateless HMAC-SHA256 `CookieChallenge` (`< 0.34×` amplification factor) while the server allocates **`0 B`** of session state until the client proves IP ownership.
- Set `RequireHandshakeCookie = false` only on trusted private LANs or VPC links to save 1 RTT on connect.

### 4. Address Migration Security Note (`AllowAddressMigration`, `AllowHeartbeatMigration`, `TryAuthenticateFrame`)
- Mobile devices and carrier-grade NATs routinely rebind UDP source ports mid-session. Address migration is **server-only** (client sessions stay pinned to their dialed endpoint). With `AllowAddressMigration = true`, a valid `Data*` datagram (passing `NegotiatedMaxPayload`, `ReplayWindow64`, and optional `TryAuthenticateFrame` checks) seamlessly updates the peer's endpoint without dropping the session.
- Unauthenticated `Heartbeat` packets (`13 B`, `Seq ∈ {0, 1}`) do **not** migrate by default (`AllowHeartbeatMigration = false`).
- `Disconnect` (`0x08`) **never** migrates and always requires the session's current peer address.
- Because transport-level migration without upper-layer crypto relies on secrecy of the 64-bit `SessionId` + replay checks, implement `IUdpTransportCallbacks.TryAuthenticateFrame` for in-place AEAD authentication **before** replay-window, migration, or idle-timeout state commits — or set `AllowAddressMigration = false` where strict source-IP pinning is required.

### 5. Linux `SO_REUSEPORT` & Kernel Socket Buffers
- On Linux, setting `UdpListenerOptions.ReusePortSockets = 2..8` binds multiple UDP sockets to the same port with one persistent `ReceiveFromAsync` loop each, letting the Linux kernel hash incoming `(srcIP, srcPort, dstIP, dstPort)` tuples across CPU cores cleanly.
- On high-concurrency servers (`1,000+` active peers), raise `SocketReceiveBufferBytes` / `SocketSendBufferBytes` to `2–8 MiB` **and** verify OS kernel limits on Linux:
  ```bash
  sysctl net.core.rmem_max net.core.wmem_max
  # Recommended for high-rate UDP game servers (e.g. 16 MiB):
  # sudo sysctl -w net.core.rmem_max=16777216 net.core.wmem_max=16777216
  ```
- Remember that `UdpFrameLease` owns a pinned POH slab slot from `DatagramSlabPool` until `lease.Dispose()` is called — dispose leases promptly (or size `MaxDatagramSlots` for your max in-flight queue depth). Monitor `host.PoolExhaustedDrops` or hook `UdpNetworkHostOptions.OnDatagramPoolExhausted` to detect inbound drops under pool saturation. For single-connection clients (`MaxConnections = 1`), the default `MaxDatagramSlots` (`32` slots ≈ `38 KiB`) keeps per-client RAM tiny.

### 6. Handling Application-Critical Messages Over UDP
`DuneNetworkingUDP` intentionally has no retransmission queue or Head-of-Line blocking. For rare one-off control actions over lossy links (such as a session login/join request), simply make the handler idempotent and retry from your application loop if no reply arrives within a short timeout.
