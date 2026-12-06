# Implementation Plan: Full WebSocket Data Tunneling for `sqlite-p2p`

## Phase 1: Configuration & Engine Options (`pkg/config`, `pkg/p2p`) [checkpoint: 4220246]
- [x] Task: Add `TransportMode` and `WSTunnelConfig` to `pkg/config/config.go` (d33522a)
    - [x] Write failing unit tests in `pkg/config/config_test.go` for `TransportMode` defaults (`""` -> `"swarm"`), `WSTunnelConfig` defaults (`PingIntervalSec=25`, `ReconnectInitialMs=500`, `ReconnectMaxMs=30000`, `MaxFrameBytes=4MiB`), and `NodeConfig.Validate()` error cases.
    - [x] Implement `TransportMode` constants (`TransportSwarm`, `TransportWSTunnel`, `TransportHybrid`), `WSTunnelConfig` struct, `EffectiveTransportMode()`, default normalization, and `Validate()` updates in `pkg/config/config.go` to pass tests.
- [x] Task: Expose `TransportMode`, `WSTunnel`, and `InProcessHub` in `pkg/p2p/engine.go` (fd396b2)
    - [x] Write failing tests in `pkg/p2p/engine_test.go` verifying `EngineOptions` validation (allowing `InProcessHub != nil` without `TunnelURL`) and `OpenEngineFromNodeConfig` mapping.
    - [x] Add `TransportMode`, `WSTunnel *config.WSTunnelConfig`, and `InProcessHub` (narrow interface) to `EngineOptions` and wire them in `OpenEngine` / `OpenEngineFromNodeConfig`.
- [x] Task: Conductor - User Manual Verification 'Phase 1: Configuration & Engine Options' (Protocol in workflow.md)

## Phase 2: Binary Framing & `TunnelConn` (`internal/p2p/ws_conn.go`) [checkpoint: 2242846]
- [x] Task: Implement 66-byte binary frame encoder/decoder (8df0b15)
    - [x] Write failing unit tests in `internal/p2p/ws_transport_test.go` covering round-trip encode/decode for `FramePeerAnnounce` (`0x01`), `FrameStreamData` (`0x02`), `FramePeerLeave` (`0x03`), `FrameNIP42Challenge` (`0x04`), `FrameNIP42Response` (`0x05`), invalid version/length rejection, and `MaxFrameBytes` overflow enforcement.
    - [x] Implement 66-byte header codec (`Version | MsgType | SrcPubKey | DstPubKey | Payload`) in `internal/p2p/ws_conn.go`.
- [x] Task: Implement `TunnelConn` (`net.Conn`) with bounded queues and deadlines (a1e60f0)
    - [x] Write failing unit tests in `internal/p2p/ws_transport_test.go` for partial `Read` buffering, concurrent `Read`/`Write`/`Close`, `SetDeadline`/`SetReadDeadline`/`SetWriteDeadline` timeouts, blocking `Write` backpressure, and inbound queue overflow eviction.
    - [x] Implement `TunnelConn` satisfying `net.Conn` in `internal/p2p/ws_conn.go` and verify `go test -race ./internal/p2p/...`.
- [x] Task: Conductor - User Manual Verification 'Phase 2: Binary Framing & TunnelConn' (Protocol in workflow.md)

## Phase 3: Embeddable `WSTunnelHub` & `InProcessHub` (`internal/p2p/ws_relay_hub.go`) [checkpoint: 0a2f896]
- [x] Task: Implement `WSTunnelHub` HTTP handler, authentication, and anti-spoofing (eac76a3)
    - [x] Write failing tests in `internal/p2p/ws_transport_test.go` for `/p2p-tunnel/{swarm_topic_hex}` validation (`HTTP 400` on invalid topic), `Authorization: Bearer` rejection/acceptance, optional NIP-42 `kind: 22242` challenge-response, and dropping frames whose `SrcPubKey` mismatches `X-P2P-Peer-PubKey`.
    - [x] Implement `WSTunnelHub.ServeHTTP` using `github.com/gorilla/websocket` in `internal/p2p/ws_relay_hub.go`.
- [x] Task: Implement `AttachLocalPeer` and duplicate-peer session replacement (f7d816a)
    - [x] Write failing tests in `internal/p2p/ws_transport_test.go` for in-process `AttachLocalPeer` frame routing between local and remote peers, `FramePeerAnnounce`/`FramePeerLeave` broadcast, and atomic stale-socket eviction on duplicate `PeerPubKey` reconnect.
    - [x] Implement `AttachLocalPeer` and concurrency-safe topic/peer routing in `internal/p2p/ws_relay_hub.go`.
- [x] Task: Conductor - User Manual Verification 'Phase 3: Embeddable WSTunnelHub & InProcessHub' (Protocol in workflow.md)

## Phase 4: Outbound `WSTunnelClient` & Engine Integration (`internal/p2p/ws_client.go`, `pkg/p2p/engine.go`) [checkpoint: 3384001]
- [x] Task: Implement `WSTunnelClient` with keepalives, backoff, and fallback URLs (0a9b2e5)
    - [x] Write failing tests in `internal/p2p/ws_transport_test.go` for outbound dial, `FramePeerAnnounce` on connect, `FramePeerLeave` on close, Ping/Pong `PongWait` timeout detection, jittered exponential backoff reconnect after forced `1000`/`1006` disconnect, and fallback URL rotation.
    - [x] Implement `WSTunnelClient` in `internal/p2p/ws_client.go`.
- [x] Task: Integrate WebSocket tunnel & hybrid deduplication into `pkg/p2p/engine.go` (c395871)
    - [x] Write failing tests in `pkg/p2p/engine_test.go` for: (1) `"ws-tunnel"` skipping `SwarmManager`/DHT/UDP beacon and using `secretstream.KeyPair`, (2) deterministic `isInitiator` (`bytes.Compare`) + `secretstream.Upgrade` + `ReplicationPolicy.IsAllowed` gating, (3) `"hybrid"` first-handshake-wins deduplication (preferring Swarm on tie), and (4) `Engine.Policy()`, `SetPolicy()`, `DisconnectPeer()`, and `EvictDisallowed()` over tunnel sessions.
    - [x] Wire `WSTunnelClient` / `InProcessHub` lifecycle, `secretstream.Upgrade` peer handler, policy enforcement, and hybrid deduplication into `pkg/p2p/engine.go`.
- [x] Task: Conductor - User Manual Verification 'Phase 4: Outbound WSTunnelClient & Engine Integration' (Protocol in workflow.md)

## Phase 5: End-to-End Verification, Tooling & Documentation [checkpoint: 1d3a706]
- [x] Task: Implement E2E test suite (`tests/ws_tunnel_e2e_test.go`) and verify coverage gates (156a458)
    - [x] Write E2E tests covering: (1) Swarm-disabled `TransportWSTunnel` relational + KV sync, (2) co-located `InProcessHub` + remote `WSTunnelClient` bidirectional sync + LWW resolution, (3) mid-sync forced disconnect & reconnect convergence, (4) simulated Cloud Run cold-start DB/feed wipe & recovery, and (5) unauthorized Bearer/NIP-42/blacklisted peer rejection.
    - [x] Run `CGO_ENABLED=0 go test -race -v -cover ./...` and confirm >80% coverage across new and modified packages.
- [x] Task: Update protocol docs, operational guides, and E2E CLI (f853fc2)
    - [x] Document `/p2p-tunnel/{swarm_topic_hex}` and 66-byte binary framing in `docs/nostr-buzz-relay-protocol.yaml`.
    - [x] Document `TransportMode`, `ws-tunnel` / `hybrid`, and Cloud Run `--max-instances=1` / deterministic `NodeID` requirements in `README.md` and `ARCHITECTURE.md`.
    - [x] Add `ws-tunnel` / `hybrid` support to `cmd/e2e-replication`.
- [x] Task: Conductor - User Manual Verification 'Phase 5: End-to-End Verification, Tooling & Documentation' (Protocol in workflow.md)
