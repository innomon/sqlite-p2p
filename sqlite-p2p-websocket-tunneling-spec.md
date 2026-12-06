# Technical Specification: Full WebSocket Data Tunneling for `sqlite-p2p`

**Target Repository:** `innomon/sqlite-p2p` (Pure Go, `CGO_ENABLED=0`)  
**Document Purpose:** Implementation blueprint for an autonomous coding agent to add configurable WebSocket data tunneling (`nostr-ws` / `hybrid` transport modes) alongside existing Hyperswarm/HyperDHT P2P replication.  
**Primary Use Case:** Bidirectional SQLite P2P replication between an edge node behind a strict NAT/firewall (e.g., Raspberry Pi 4) and an ephemeral/stateless cloud container (e.g., Google Cloud Run serving `nyay.info` and hosting a Buzz Nostr relay) with zero open inbound ports on the edge node and only standard HTTPS/WSS (`port 443`) on the cloud endpoint.

---

## 1. Executive Summary & Architectural Goals

Currently, `sqlite-p2p` supports `CrossLANMode: "nostr"` for peer discovery (exchanging `IP:Port` advertisements via `kind: 30078` events over a Buzz Nostr Relay), while actual replication traffic travels over direct Hyperswarm TCP/UDP connections. When both peers reside behind restrictive NATs or serverless ingress layers (such as Google Cloud Run, which only permits inbound HTTP/1.1, HTTP/2, and WebSockets on a single port), direct Swarm dialing fails.

This specification introduces **Full WebSocket Data Tunneling**, enabling peers to multiplex and stream encrypted `SecretStream` (`go-pear/pkg/secretstream`) replication frames directly over persistent outbound TLS WebSockets (`wss://`) or an in-process memory transport when co-located with the Buzz relay server.

### Core Requirements

1. **Zero-CGO & Pure Go:** Maintain strict `CGO_ENABLED=0` compatibility across Linux (`amd64`, `arm64`), macOS, and Windows.
2. **Transport-Agnostic Replication Core:** Do not modify SQLite CDC triggers (`_p2p_cdc_outbox`), LWW conflict resolution, AES-256-GCM crypto-shredding, or `ChangesetFeed` / `Autobase` formats. Wrap WebSocket connections in a standard `net.Conn` adapter (`TunnelConn`), upgrade them with `secretstream.Upgrade(...)`, and pass the resulting encrypted stream to `Replicator.HandleConnection`.
3. **Configurable Transport Modes:** Allow operators to choose between direct Swarm (`"swarm"`), WebSocket tunnel (`"ws-tunnel"`), or simultaneous dual-transport (`"hybrid"`).
4. **Co-Located In-Process Bypass:** Support an in-memory transport (`inproc`) so a Cloud Run Go binary hosting both `sqlite-p2p` and the Buzz Relay does not hairpin traffic over the public internet.
5. **Cloud Run Resilience:** Handle forced 60-minute WebSocket disconnects, scale-to-zero cold starts, and ephemeral disk resets gracefully with automatic reconnection and sequence catch-up.

---

## 2. Repository Integration Map

The coding agent should inspect and modify the following packages in `innomon/sqlite-p2p`:

```text
sqlite-p2p/
├── pkg/
│   ├── config/
│   │   └── config.go               # Add TransportMode & WSTunnelConfig structs + validation
│   └── p2p/
│       └── engine.go               # Wire TransportMode, WSTunnel, InProcessHub & hybrid dedup in OpenEngine / Close
├── internal/
│   └── p2p/
│       ├── ws_conn.go              # NEW: Binary WebSocket -> net.Conn adapter with 66B framing & deadlines
│       ├── ws_client.go            # NEW: Outbound WSS tunnel client with exponential backoff & auth
│       ├── ws_relay_hub.go         # NEW: Embeddable server-side WebSocket tunnel broker (for Buzz relay)
│       └── ws_transport_test.go    # NEW: Unit & integration tests (>80% coverage gate)
├── tests/
│   └── ws_tunnel_e2e_test.go       # NEW: End-to-end SQLite sync, reconnect & cold-start recovery tests
└── docs/
    └── nostr-buzz-relay-protocol.yaml # Document /p2p-tunnel/{topic} endpoint & frame protocol
```

---

## 3. Configuration Schema (`pkg/config`)

Extend `NodeConfig` and `EngineOptions` to support WebSocket tunneling without breaking existing YAML/JSON configurations.

### 3.1 Go Struct Definitions

```go
// TransportMode defines how Hypercore replication bytes are carried between peers.
type TransportMode string

const (
 // TransportSwarm uses direct Hyperswarm TCP/UDP connections (default, backwards-compatible).
 TransportSwarm TransportMode = "swarm"
 // TransportWSTunnel routes all replication streams over WebSocket tunnels (wss:// or in-process).
 TransportWSTunnel TransportMode = "ws-tunnel"
 // TransportHybrid runs both Swarm and WSTunnel concurrently, deduplicating peers by Curve25519 SecretStream pubkey.
 TransportHybrid TransportMode = "hybrid"
)

// WSTunnelConfig configures full binary data tunneling over WebSockets.
// Note: Runtime dependencies such as InProcessHub belong on p2p.EngineOptions
// in pkg/p2p/engine.go (matching *sql.DB, *policy.ReplicationPolicy, and *slog.Logger),
// keeping pkg/config purely serializable.
type WSTunnelConfig struct {
 // Enabled activates WebSocket data tunneling when TransportMode is "ws-tunnel" or "hybrid".
 Enabled bool `json:"enabled" yaml:"enabled"`

 // TunnelURL is the base WebSocket endpoint on the Buzz relay (e.g., "wss://nyay.info/p2p-tunnel").
 // The client appends "/<swarm_topic_hex>" unless URL already includes the topic path.
 TunnelURL string `json:"tunnel_url" yaml:"tunnel_url"`

 // FallbackURLs lists secondary relay tunnel endpoints for high availability.
 FallbackURLs []string `json:"fallback_urls,omitempty" yaml:"fallback_urls,omitempty"`

 // AuthToken is an optional Bearer token or pre-shared secret sent during the WS handshake.
 AuthToken string `json:"auth_token,omitempty" yaml:"auth_token,omitempty"`

 // UseNIP42Auth enables Nostr NIP-42 challenge-response authentication on connect.
 UseNIP42Auth bool `json:"use_nip42_auth" yaml:"use_nip42_auth"`

 // PingIntervalSec controls WebSocket keepalive pings (default: 25s, safe for Cloud Run/proxies).
 PingIntervalSec int `json:"ping_interval_sec,omitempty" yaml:"ping_interval_sec,omitempty"`

 // ReconnectInitialMs is the initial backoff delay after disconnect (default: 500ms).
 ReconnectInitialMs int `json:"reconnect_initial_ms,omitempty" yaml:"reconnect_initial_ms,omitempty"`

 // ReconnectMaxMs caps exponential backoff (default: 30000ms).
 ReconnectMaxMs int `json:"reconnect_max_ms,omitempty" yaml:"reconnect_max_ms,omitempty"`

 // MaxFrameBytes limits incoming WebSocket binary frame size to prevent OOM (default: 4194304 / 4 MiB).
 MaxFrameBytes int `json:"max_frame_bytes,omitempty" yaml:"max_frame_bytes,omitempty"`
}
```

### 3.2 Validation & Defaults Rules

1. If `TransportMode` is empty (`""`), default to `TransportSwarm` to preserve 100% backwards compatibility (`EffectiveTransportMode()`).
2. In `NodeConfig.Validate()`, if `TransportMode` is `"ws-tunnel"` or `"hybrid"`, require `WSTunnel != nil && WSTunnel.TunnelURL != ""` (in `OpenEngine`, allow `opts.InProcessHub != nil` to satisfy this requirement without `TunnelURL`). Return a descriptive configuration error otherwise.
3. Apply safe defaults during config normalization:
   * `PingIntervalSec`: `25` (prevents idle proxy drops while staying well under Cloud Run's timeout).
   * `ReconnectInitialMs`: `500`
   * `ReconnectMaxMs`: `30000`
   * `MaxFrameBytes`: `4 * 1024 * 1024` (4 MiB)

---

## 4. Wire Protocol & Framing Specification

To keep overhead minimal (no Base64 bloat) and avoid Nostr event size limits, WebSocket data tunneling uses **WebSocket Binary Messages (`OpcodeBinary = 2`)** over a dedicated sub-route on the Buzz relay server.

### 4.1 Endpoint & Handshake

* **Route:** `GET /p2p-tunnel/{swarm_topic_hex}` (upgraded to WebSocket via `HTTP 101 Switching Protocols`).
* **Validation:** `{swarm_topic_hex}` MUST be a valid 64-character lowercase hex string representing the 32-byte `SwarmTopic`. Reject invalid topics with `HTTP 400 Bad Request`.
* **Headers sent by Client:**
  * `Authorization: Bearer <AuthToken>` (if `AuthToken` is configured)
  * `X-P2P-Peer-PubKey: <curve25519_pubkey_hex>` (32-byte `secretstream.KeyPair.Public` Swarm static public key of connecting peer)
  * `X-P2P-Node-ID: <node_id>` (optional human-readable identifier for structured logging)

### 4.2 Tunnel Control & Data Multiplexing Frame

Because a single Buzz relay room (`{swarm_topic_hex}`) may host multiple peers (`N >= 2`), the relay acts as a **layer-2 frame router** for peers in the same topic. Each binary WebSocket message carries a compact 66-byte header followed by the encrypted `SecretStream` payload:

```text
+-------------------+-------------------+-------------------+------------------------+
| Version (1 byte)  | MsgType (1 byte)  | SrcPubKey (32 B)  | DstPubKey (32 B)       |
+-------------------+-------------------+-------------------+------------------------+
| Payload (Variable length, raw SecretStream / Hypercore encrypted bytes)            |
+------------------------------------------------------------------------------------+
```

* **`Version` (`0x01`):** Protocol version byte.
* **`MsgType`:**
  * `0x01` (`FramePeerAnnounce`): Sent on connect; `DstPubKey` is all zeros (`0x00...00`). Relay broadcasts to all active peers in the topic so they can initiate a `SecretStream` handshake.
  * `0x02` (`FrameStreamData`): Point-to-point encrypted `SecretStream` bytes routed by the relay strictly to the connection matching `DstPubKey`.
  * `0x03` (`FramePeerLeave`): Sent on graceful shutdown (`engine.Close()`); relay notifies peers and cleans up routing tables.
  * `0x04` (`FrameNIP42Challenge`) / `0x05` (`FrameNIP42Response`): Optional JSON payload containing Nostr `kind: 22242` signed auth event if `UseNIP42Auth` is enabled.

### 4.3 Security & Anti-Spoofing Rules

1. **End-to-End Encryption:** The Buzz relay only sees `SrcPubKey`, `DstPubKey`, and opaque `SecretStream` ciphertext. It cannot read SQLite records or forge Hypercore signatures.
2. **Source Key Binding:** Upon handshake (and optional NIP-42 verification), the relay hub binds the authenticated `SrcPubKey` to that WebSocket connection and rejects/drops any frame whose `SrcPubKey` header does not match the connection's authenticated key.
3. **Peer Gating Integration:** Once a virtual `net.Conn` (`TunnelConn`) is established for a remote `SrcPubKey`, upgrade it with `secretstream.Upgrade(conn, localKeyPair, isInitiator)` (which cryptographically authenticates the peer's Curve25519 `remoteStatic` key) and verify `policy.IsAllowed(remoteStatic)` against `sqlite-p2p`'s existing `all` / `whitelist` / `blacklist` `ReplicationPolicy` before passing the stream to `Replicator.HandleConnection`.

---

## 5. Component Design Details

### 5.1 Virtual `net.Conn` Adapter (`internal/p2p/ws_conn.go`)

Implement `TunnelConn` satisfying Go's standard `net.Conn` interface (`Read`, `Write`, `Close`, `LocalAddr`, `RemoteAddr`, `SetDeadline`, `SetReadDeadline`, `SetWriteDeadline`):

* **`Read(b []byte)`:** Reads from a bounded `chan []byte` fed by the WebSocket multiplexer for a specific `(localPubKey, remotePubKey)` pair. Buffers partial reads cleanly if `len(b)` is smaller than the incoming frame.
* **`Write(b []byte)`:** Prepends the 66-byte header (`Version=0x01`, `MsgType=0x02`, `SrcPubKey`, `DstPubKey`) and enqueues the binary message onto the thread-safe WebSocket writer loop.
* **Deadlines & Timeouts:** Implement `SetDeadline` using `time.Timer` or context cancellation so Hyperswarm's Noise/SecretStream handshake timeouts work identically to TCP sockets.

### 5.2 Outbound Tunnel Client (`internal/p2p/ws_client.go`)

Used by edge nodes (e.g., Raspberry Pi 4 behind NAT):

1. Dials `TunnelURL + "/" + hex.EncodeToString(swarmTopic[:])` over TLS (`wss://`).
2. Sends `FramePeerAnnounce` (`0x01`) immediately upon connection.
3. Spawns a heartbeat ticker (`PingIntervalSec`) sending WebSocket `PingMessage` frames and enforcing a `PongWait` deadline (`2 * PingIntervalSec + 5s`) to detect silent half-open TCP drops.
4. When a `FramePeerAnnounce` arrives from a new `SrcPubKey`, instantiates a `TunnelConn` and invokes the Engine's tunnel peer handler:
   * Determines `isInitiator` deterministically (`bytes.Compare(localPK[:], remotePK[:]) < 0`) so both sides never simultaneously act as initiator or responder.
   * Performs `secretstream.Upgrade(tunnelConn, localKeyPair, isInitiator)` (Noise XX).
   * Verifies `policy.IsAllowed(remotePK)` (and deduplicates in `"hybrid"` mode).
   * Hands the encrypted `*secretstream.Conn` to `replicator.HandleConnection(secConn)`.
5. On disconnect (including Cloud Run's mandatory 60-minute connection reset), closes active `TunnelConn` instances and reconnects using jittered exponential backoff (`ReconnectInitialMs` up to `ReconnectMaxMs`).

### 5.3 Embeddable Server Broker (`internal/p2p/ws_relay_hub.go`)

Designed to be imported directly by the Buzz Nostr Relay server (and usable standalone for testing):

* Exposes `http.Handler` method: `ServeHTTP(w http.ResponseWriter, r *http.Request)` for `/p2p-tunnel/{topic}`.
* Maintains a concurrency-safe registry (`sync.RWMutex`): `map[SwarmTopic]map[PeerPubKey]*hubSession`.
* Supports `AttachLocalPeer(topic SwarmTopic, pubKey PeerPubKey) (PeerTransport, error)` so the co-located Cloud Run `sqlite-p2p` instance participates in the exact same topic room via in-memory channels (`InProcessHub`) with zero network serialization overhead.
* **Duplicate Peer Replacement:** If a peer reconnects with the same `PeerPubKey` before the old socket times out (common during mobile/home Wi-Fi switches), close the stale socket and atomically replace it with the new session.

### 5.4 Engine Integration & Hybrid Deduplication (`pkg/p2p/engine.go`)

`OpenEngine`, `OpenEngineFromNodeConfig`, and `Engine.Close` in `pkg/p2p/engine.go` orchestrate the active transports:

* **`"ws-tunnel"` Mode:** Skip `SwarmManager` (TCP listener, `HyperDHT`, UDX socket) and the UDP `BeaconBroadcaster`. Ensure a `secretstream.KeyPair` is still available (using `opts.KeyPair` or `secretstream.GenerateKeyPair()`), and update `Engine.Policy()`, `SetPolicy()`, `DisconnectPeer()`, and `EvictDisallowed()` so they enforce policy and evict active tunnel peers even when `e.swarm == nil`.
* **`"hybrid"` Deduplication:** A peer might be reachable over both LAN/Swarm and `ws-tunnel`:
  * Track active sessions keyed by remote Curve25519 `PeerPubKey` (`[32]byte`).
  * If an active `SecretStream` session already exists for `PeerPubKey` (via `SwarmManager.Swarm().Connections()` or the WS tunnel), reject or close the redundant secondary connection (preferring direct LAN Swarm if already established, or keeping whichever completed the Noise handshake first).

---

## 6. Cloud Run & Edge Node Operational Behavior

The coding agent must ensure the implementation handles these real-world lifecycle transitions cleanly:

1. **Cloud Run 60-Minute WebSocket Termination:**
   * Cloud Run terminates WebSocket connections at `--timeout` (max 3600s).
   * The client must treat `websocket.CloseNormalClosure` / `1006 Abnormal Closure` as a normal reconnect trigger—logging at `INFO` rather than `ERROR` after the first retry—and re-sync Hypercore feeds seamlessly from the last persisted sequence number.
2. **Cloud Run Cold Start / Ephemeral Storage Wipe:**
   * When Cloud Run scales to zero (`--min-instances=0`) and later cold-starts, its `/tmp` SQLite database and Hypercore logs are empty, while the Raspberry Pi 4 holds the full append-only Hypercore history.
   * Upon reconnection, `Replicator.syncFeedToPeer` streams all persisted changesets (`0 .. feed.Len()-1`) from the Raspberry Pi 4 to Cloud Run (whose local `ChangesetFeed` has `Len() == 0`), rebuilding the SQLite state via `ReplicationEngine.ApplyRemoteChangeset`.
3. **Single Cloud Run Instance Enforcement:**
   * Document in `README.md` and `docs/` that Cloud Run deployments using ephemeral `/tmp` storage must set `--max-instances=1` and a deterministic `NodeID` to prevent split-brain Hypercore feed forks.

---

## 7. Implementation Plan & Task Checklist for Coding Agent

Execute the implementation in the following sequential steps, verifying `go test -race ./...` after each step:

* [ ] **Step 1: Configuration (`pkg/config` & `pkg/p2p`)**
  * Add `TransportMode` (`"swarm"`, `"ws-tunnel"`, `"hybrid"`) and `WSTunnelConfig` to `pkg/config/config.go` with `EffectiveTransportMode()` and validation.
  * Expose `TransportMode`, `WSTunnel *config.WSTunnelConfig`, and `InProcessHub` (typed via a narrow interface) in `p2p.EngineOptions`, and wire `TransportMode`/`WSTunnel` in `OpenEngineFromNodeConfig`.
  * Add unit tests for config parsing, defaults, and validation errors.
* [ ] **Step 2: Dependencies Check (`go.mod`)**
  * Reuse the existing `github.com/gorilla/websocket v1.5.3` dependency already pinned in `go.mod` to avoid duplicate dependencies and preserve `CGO_ENABLED=0`.
* [ ] **Step 3: Binary Framing & `TunnelConn` (`internal/p2p/ws_conn.go`)**
  * Implement 66-byte header encoder/decoder with strict bounds checks (`MaxFrameBytes`).
  * Implement `TunnelConn` (`net.Conn`) with thread-safe `Read`, `Write`, `Close`, and deadline support.
* [ ] **Step 4: Server Broker & In-Process Hub (`internal/p2p/ws_relay_hub.go`)**
  * Implement `WSTunnelHub` HTTP handler (`/p2p-tunnel/{topic}`) with Bearer token and optional NIP-42 authentication.
  * Implement `AttachLocalPeer` for zero-copy in-process Cloud Run attachment.
  * Implement stale-session eviction on duplicate `PeerPubKey` reconnect.
* [ ] **Step 5: Outbound Tunnel Client (`internal/p2p/ws_client.go`)**
  * Implement `WSTunnelClient` with TLS dialing, `Ping`/`Pong` keepalives, jittered exponential backoff reconnect, and fallback URL rotation.
* [ ] **Step 6: Engine Integration (`pkg/p2p/engine.go`)**
  * Wire `WSTunnelClient` and `InProcessHub` into `OpenEngine()`, `OpenEngineFromNodeConfig()`, and `Engine.Close()`.
  * Skip `SwarmManager` and UDP beacon initialization in `"ws-tunnel"` mode; update `Policy()`, `SetPolicy()`, `DisconnectPeer()`, and `EvictDisallowed()` to cover tunnel sessions.
  * Enforce Noise XX `secretstream.Upgrade` (with deterministic `isInitiator` tie-breaking), peer deduplication by Curve25519 `PeerPubKey` in `"hybrid"` mode, and `ReplicationPolicy.IsAllowed` gating on tunneled connections before calling `Replicator.HandleConnection`.
* [ ] **Step 7: End-to-End Tests (`tests/ws_tunnel_e2e_test.go`)**
  * Write E2E tests covering:
    1. Two SQLite nodes syncing relational and KV tables exclusively via `WSTunnelHub` (`TransportWSTunnel`) with Swarm disabled.
    2. Co-located hub node (`InProcessHub`) + remote WebSocket node bidirectional sync + LWW conflict resolution.
    3. Forced WebSocket disconnect mid-sync followed by automatic reconnection and full data convergence.
    4. Simulated Cloud Run cold-start (wiping Node A's database directory and restarting) verifying full state recovery from Node B over the WebSocket tunnel.
    5. Unauthorized peer rejection (invalid Bearer token and blacklisted `PeerPubKey`).
  * Confirm `CGO_ENABLED=0 go test -v -cover ./...` passes with **>80% coverage** across all modified and new packages.
