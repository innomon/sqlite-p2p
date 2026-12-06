# Specification: Full WebSocket Data Tunneling for `sqlite-p2p`

## 1. Overview
Add configurable WebSocket data tunneling (`ws-tunnel` and `hybrid` transport modes) and an embeddable server broker (`WSTunnelHub`) to `sqlite-p2p` so peers behind strict NATs/firewalls (e.g., Raspberry Pi 4) and ephemeral/serverless containers (e.g., Google Cloud Run on port 443) can replicate SQLite changesets bidirectionally over outbound `wss://` or in-process memory channels without modifying the SQLite CDC, LWW, or AES-256-GCM crypto-shredding layers.

## 2. Functional Requirements

### 2.1 Configuration & Engine Options (`pkg/config/config.go`, `pkg/p2p/engine.go`)
- Add `TransportMode` (`"swarm"` default, `"ws-tunnel"`, `"hybrid"`) and `WSTunnelConfig` (`Enabled`, `TunnelURL`, `FallbackURLs`, `AuthToken`, `UseNIP42Auth`, `PingIntervalSec` [25], `ReconnectInitialMs` [500], `ReconnectMaxMs` [30000], `MaxFrameBytes` [4 MiB]) to `NodeConfig`.
- Implement `EffectiveTransportMode()` (defaulting `""` -> `"swarm"`) and update `NodeConfig.Validate()` to require `WSTunnel.TunnelURL != ""` when mode is `"ws-tunnel"` or `"hybrid"`.
- Expose `TransportMode`, `WSTunnel *config.WSTunnelConfig`, and `InProcessHub` (narrow interface) on `p2p.EngineOptions`, allowing `InProcessHub != nil` to satisfy validation without `TunnelURL`. Wire `TransportMode` and `WSTunnel` in `OpenEngineFromNodeConfig`.

### 2.2 Binary Framing & `TunnelConn` (`internal/p2p/ws_conn.go`)
- Use WebSocket Binary Messages (`OpcodeBinary = 2`) with a 66-byte header: `Version (1B = 0x01) | MsgType (1B) | SrcPubKey (32B Curve25519) | DstPubKey (32B Curve25519) | Payload`.
- Support `MsgType`: `0x01` (`FramePeerAnnounce`), `0x02` (`FrameStreamData`), `0x03` (`FramePeerLeave`), `0x04` (`FrameNIP42Challenge`), `0x05` (`FrameNIP42Response`). Enforce `MaxFrameBytes` bounds checks.
- Implement `TunnelConn` satisfying `net.Conn` (`Read`, `Write`, `Close`, `LocalAddr`, `RemoteAddr`, `SetDeadline`, `SetReadDeadline`, `SetWriteDeadline`).
- Use bounded queues with backpressure: block `Write` until buffer space or deadline/close; evict/close slow or unresponsive peer sessions if the inbound frame queue overflows.

### 2.3 Embeddable Server Broker & In-Process Hub (`internal/p2p/ws_relay_hub.go`)
- Implement `WSTunnelHub` exposing `http.Handler` at `/p2p-tunnel/{swarm_topic_hex}` (validating 64-char lowercase hex topic; `HTTP 400` otherwise).
- Authenticate connections via `Authorization: Bearer <AuthToken>` and optional NIP-42 (`kind: 22242`) challenge-response, binding `X-P2P-Peer-PubKey` (32-byte Curve25519 `secretstream.KeyPair.Public`) to the session and dropping frames with spoofed `SrcPubKey`.
- Support `AttachLocalPeer(topic, pubKey)` for zero-copy in-process Cloud Run attachment and atomic stale-session replacement on duplicate `PeerPubKey` reconnect.

### 2.4 Outbound Tunnel Client (`internal/p2p/ws_client.go`)
- Implement `WSTunnelClient` dialing `TunnelURL + "/" + hex(topic)` over `wss://` using `github.com/gorilla/websocket`.
- Send `FramePeerAnnounce` on connect and `FramePeerLeave` on close; run `PingIntervalSec` keepalives with `PongWait = 2*PingIntervalSec + 5s`.
- Handle disconnects (including Cloud Run's 60-minute `1000`/`1006` termination) with jittered exponential backoff (`ReconnectInitialMs`..`ReconnectMaxMs`), fallback URL rotation, and `INFO`-level logging after initial retry.

### 2.5 Engine Integration & Hybrid Deduplication (`pkg/p2p/engine.go`)
- In `"ws-tunnel"` mode, skip `SwarmManager`, `HyperDHT`, and UDP `BeaconBroadcaster`; ensure a `secretstream.KeyPair` is initialized (`opts.KeyPair` or `secretstream.GenerateKeyPair()`).
- For each tunneled peer, determine `isInitiator` deterministically (`bytes.Compare(localPK[:], remotePK[:]) < 0`), run `secretstream.Upgrade(tunnelConn, keyPair, isInitiator)`, verify `policy.IsAllowed(remoteStatic)`, deduplicate in `"hybrid"` mode (first-handshake-wins, preferring direct Swarm on tie), and pass `*secretstream.Conn` to `Replicator.HandleConnection`.
- Update `Engine.Policy()`, `SetPolicy()`, `DisconnectPeer()`, and `EvictDisallowed()` to manage active tunnel sessions alongside `SwarmManager`.

### 2.6 Documentation & Tooling
- Update `docs/nostr-buzz-relay-protocol.yaml` with `/p2p-tunnel/{swarm_topic_hex}` and the 66-byte binary frame spec.
- Update `README.md` and `ARCHITECTURE.md` with `TransportMode` usage and Cloud Run constraints (`--max-instances=1`, deterministic `NodeID`).
- Update `cmd/e2e-replication` to support `ws-tunnel` / `hybrid` testing.

## 3. Non-Functional Requirements
- Maintain `CGO_ENABLED=0` and reuse `github.com/gorilla/websocket v1.5.3` (no duplicate WS dependencies).
- Pass `CGO_ENABLED=0 go test -race ./...` with >80% coverage across new/modified packages.
- Preserve existing SQLite CDC triggers, LWW conflict resolution, AES-256-GCM crypto-shredding, and `ChangesetFeed` formats unchanged.

## 4. Acceptance Criteria
1. Two SQLite nodes sync relational and KV tables exclusively over `WSTunnelHub` (`TransportWSTunnel`) with Swarm disabled.
2. Co-located `InProcessHub` node + remote `WSTunnelClient` node sync bidirectionally with LWW conflict resolution.
3. Forced WebSocket disconnect mid-sync triggers automatic reconnect and full data convergence.
4. Simulated Cloud Run cold-start (empty DB/feed dir on restart) recovers full state from edge peer via `Replicator.syncFeedToPeer`.
5. Unauthorized peers (bad Bearer token, failed NIP-42 auth, or blacklisted `PeerPubKey`) are rejected/evicted.

## 5. Out of Scope
- Multi-instance horizontal scaling of stateful Cloud Run `/tmp` SQLite nodes (`--max-instances > 1`).
- Replacing `Replicator` framing with native Hypercore sparse range-sync wire protocol.
