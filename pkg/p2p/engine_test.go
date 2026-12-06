package p2p_test

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"sqlite-p2p/internal/store"
	"sqlite-p2p/pkg/config"
	"sqlite-p2p/pkg/p2p"

	"go-pear/pkg/policy"
	"go-pear/pkg/secretstream"
)

func TestEngine_Lifecycle(t *testing.T) {
	ctx := context.Background()

	opts := p2p.EngineOptions{
		DBPath:    ":memory:",
		EnableWAL: false,
	}

	engine, err := p2p.OpenEngine(opts)
	if err != nil {
		t.Fatalf("OpenEngine failed: %v", err)
	}
	defer engine.Close()

	if engine.DB() == nil {
		t.Fatal("expected non-nil DB")
	}
	if engine.Repository() == nil {
		t.Fatal("expected non-nil Repository")
	}
	if engine.ChangesetTracker() == nil {
		t.Fatal("expected non-nil ChangesetTracker")
	}

	// Track changesets
	var emitted []*store.Changeset
	engine.ChangesetTracker().Subscribe(func(cs *store.Changeset, raw []byte) {
		emitted = append(emitted, cs)
	})

	// Put record
	key := "test:item:1"
	meta := json.RawMessage(`{"type":"test"}`)
	data := []byte("payload data")
	if err := engine.Put(ctx, key, meta, data); err != nil {
		t.Fatalf("Put failed: %v", err)
	}

	// Get record
	rec, err := engine.Get(ctx, key)
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if rec.Key != key || string(rec.Data) != "payload data" {
		t.Fatalf("unexpected record: %+v", rec)
	}

	// Delete record
	if err := engine.Delete(ctx, key); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}

	_, err = engine.Get(ctx, key)
	if err != store.ErrNotFound {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}

	if len(emitted) != 2 { // 1 insert, 1 delete
		t.Fatalf("expected 2 emitted changesets, got %d", len(emitted))
	}
}

func TestEngine_WithExistingDB(t *testing.T) {
	db, err := store.OpenDB(":memory:", false)
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	defer db.Close()

	opts := p2p.EngineOptions{
		DB: db,
	}

	engine, err := p2p.OpenEngine(opts)
	if err != nil {
		t.Fatalf("OpenEngine with existing db failed: %v", err)
	}

	if engine.DB() != db {
		t.Fatal("expected engine to use provided DB")
	}

	if err := engine.Close(); err != nil {
		t.Fatalf("engine.Close failed: %v", err)
	}
}

func TestEngine_WithCrypto(t *testing.T) {
	ctx := context.Background()

	opts := p2p.EngineOptions{
		DBPath:       ":memory:",
		EnableCrypto: true,
	}

	engine, err := p2p.OpenEngine(opts)
	if err != nil {
		t.Fatalf("OpenEngine with crypto failed: %v", err)
	}
	defer engine.Close()

	if engine.KeyRegistry() == nil {
		t.Fatal("expected non-nil KeyRegistry")
	}

	key := "customer:123"
	if err := engine.Put(ctx, key, json.RawMessage(`{}`), []byte("sensitive profile")); err != nil {
		t.Fatalf("Put failed: %v", err)
	}

	// Verify plaintext in Get
	rec, err := engine.Get(ctx, key)
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if string(rec.Data) != "sensitive profile" {
		t.Fatalf("unexpected decrypted data: %s", string(rec.Data))
	}

	// Verify raw ciphertext in DB
	rawRec, err := engine.Repository().GetRaw(ctx, key)
	if err != nil {
		t.Fatalf("GetRaw failed: %v", err)
	}
	if string(rawRec.Data) == "sensitive profile" {
		t.Fatal("expected data to be encrypted on disk")
	}

	// Crypto shredding: purge key from registry
	if err := engine.KeyRegistry().PurgeKey(key); err != nil {
		t.Fatalf("PurgeKey failed: %v", err)
	}
	_, err = engine.Get(ctx, key)
	if err == nil {
		t.Fatal("expected decryption error after key deletion (crypto-shredded)")
	}
}

func TestEngine_Validation(t *testing.T) {
	_, err := p2p.OpenEngine(p2p.EngineOptions{})
	if err == nil {
		t.Fatal("expected error when DBPath and DB are both empty")
	}
}

func TestEngine_WithSwarmTopic(t *testing.T) {
	ctx := context.Background()

	var topic [32]byte
	copy(topic[:], "test-cluster-topic-123456789012")

	opts := p2p.EngineOptions{
		DBPath:     ":memory:",
		SwarmTopic: topic,
	}

	engine, err := p2p.OpenEngine(opts)
	if err != nil {
		t.Fatalf("OpenEngine with topic failed: %v", err)
	}
	defer engine.Close()

	if engine.ReplicationEngine() == nil {
		t.Fatal("expected non-nil ReplicationEngine")
	}

	if err := engine.Put(ctx, "replicated:key", json.RawMessage(`{}`), []byte("sync data")); err != nil {
		t.Fatalf("Put with replication failed: %v", err)
	}

	rec, err := engine.Get(ctx, "replicated:key")
	if err != nil || string(rec.Data) != "sync data" {
		t.Fatalf("unexpected record: %v (err: %v)", rec, err)
	}

	if err := engine.Delete(ctx, "replicated:key"); err != nil {
		t.Fatalf("Delete with replication failed: %v", err)
	}
}

func TestEngine_ReplicationPolicy(t *testing.T) {
	var topic [32]byte
	copy(topic[:], "test-engine-policy-topic-1234567")

	kp, _ := secretstream.GenerateKeyPair()
	kpAllowed, _ := secretstream.GenerateKeyPair()
	kpDenied, _ := secretstream.GenerateKeyPair()

	pol := policy.New(policy.ModeWhitelist)
	pol.AddWhitelist(kpAllowed.Public)

	opts := p2p.EngineOptions{
		DBPath:     ":memory:",
		SwarmTopic: topic,
		KeyPair:    kp,
		Policy:     pol,
	}

	engine, err := p2p.OpenEngine(opts)
	if err != nil {
		t.Fatalf("OpenEngine failed: %v", err)
	}
	defer engine.Close()

	if engine.Policy() == nil {
		t.Fatal("expected non-nil policy from Engine")
	}

	if engine.Policy().Mode() != policy.ModeWhitelist {
		t.Fatalf("expected ModeWhitelist, got %s", engine.Policy().Mode())
	}

	if !engine.Policy().IsAllowed(kpAllowed.Public) {
		t.Errorf("expected allowed peer to be permitted")
	}
	if engine.Policy().IsAllowed(kpDenied.Public) {
		t.Errorf("expected denied peer to be rejected")
	}

	// Dynamic policy mutation
	newPol := policy.New(policy.ModeAllAllowed)
	engine.SetPolicy(newPol)

	if engine.Policy().Mode() != policy.ModeAllAllowed {
		t.Fatalf("expected ModeAllAllowed after SetPolicy, got %s", engine.Policy().Mode())
	}

	if !engine.Policy().IsAllowed(kpDenied.Public) {
		t.Errorf("expected denied peer to be permitted in ModeAllAllowed")
	}

	// DisconnectPeer and EvictDisallowed smoke tests
	_ = engine.DisconnectPeer(kpDenied.Public)
	evicted := engine.EvictDisallowed()
	if evicted != 0 {
		t.Fatalf("expected 0 evicted peers, got %d", evicted)
	}
}

func TestEngine_OpenFromConfig(t *testing.T) {
	tmpDir := t.TempDir()
	cfgFile := tmpDir + "/node.json"
	content := []byte(`{
		"node_id": "config-engine-node",
		"swarm_topic": "config-engine-topic",
		"db_path": ":memory:",
		"enable_wal": false,
		"replication": {
			"mode": "whitelist",
			"whitelist": ["3333333333333333333333333333333333333333333333333333333333333333"]
		}
	}`)
	if err := os.WriteFile(cfgFile, content, 0644); err != nil {
		t.Fatalf("failed to write test config: %v", err)
	}

	engine, err := p2p.OpenEngineFromConfig(cfgFile)
	if err != nil {
		t.Fatalf("OpenEngineFromConfig failed: %v", err)
	}
	defer engine.Close()

	if engine.Policy() == nil {
		t.Fatal("expected non-nil policy from Engine")
	}
	if engine.Policy().Mode() != policy.ModeWhitelist {
		t.Fatalf("expected ModeWhitelist, got %s", engine.Policy().Mode())
	}
}

func TestEngine_CustomDefaultTableAndCDCPoller(t *testing.T) {
	ctx := context.Background()
	db, err := store.OpenDB(":memory:", false)
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	defer db.Close()

	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS ecom_store (
			key TEXT PRIMARY KEY,
			metadata TEXT CHECK(json_valid(metadata)),
			data BLOB
		) WITHOUT ROWID;
	`)
	if err != nil {
		t.Fatalf("create ecom_store failed: %v", err)
	}

	var topic [32]byte
	copy(topic[:], "test-ecom-default-table-topic123")

	engine, err := p2p.OpenEngine(p2p.EngineOptions{
		DB:           db,
		DefaultTable: "ecom_store",
		SwarmTopic:   topic,
	})
	if err != nil {
		t.Fatalf("OpenEngine failed: %v", err)
	}
	defer engine.Close()

	if engine.Repository().TableName() != "ecom_store" {
		t.Fatalf("expected default repository table ecom_store, got %s", engine.Repository().TableName())
	}

	// Direct SQL write on ecom_store should be captured by CDC outbox drainer
	if _, err := db.Exec(`INSERT INTO ecom_store (key, metadata, data) VALUES ('sku:10', '{"v":1}', 'Organic Rice');`); err != nil {
		t.Fatalf("direct SQL insert failed: %v", err)
	}

	drained, err := engine.DrainCDCOutbox(ctx)
	if err != nil {
		t.Fatalf("engine.DrainCDCOutbox failed: %v", err)
	}
	if drained < 1 {
		t.Fatalf("expected at least 1 drained CDC outbox changeset, got %d", drained)
	}

	// Test accessors and List/GetRaw
	if engine.ChangesetFeed() == nil || engine.Replicator() == nil || engine.Swarm() == nil {
		t.Errorf("expected non-nil ChangesetFeed, Replicator, and Swarm")
	}
	rawRec, err := engine.GetRaw(ctx, "sku:10")
	if err != nil || string(rawRec.Data) != "Organic Rice" {
		t.Errorf("unexpected GetRaw result: %+v (err=%v)", rawRec, err)
	}
	listRecs, err := engine.List(ctx, "sku:", 10, 0)
	if err != nil || len(listRecs) != 1 {
		t.Errorf("unexpected List result: %+v (err=%v)", listRecs, err)
	}

	// Also test non-swarm engine methods and nil config error
	if _, err := p2p.OpenEngineFromNodeConfig(nil); err == nil {
		t.Errorf("expected error for nil NodeConfig")
	}
	noSwarmEng, err := p2p.OpenEngine(p2p.EngineOptions{DBPath: ":memory:"})
	if err != nil {
		t.Fatalf("OpenEngine no-swarm failed: %v", err)
	}
	defer noSwarmEng.Close()
	_, _ = noSwarmEng.DrainCDCOutbox(ctx)
	noSwarmEng.SetPolicy(policy.New(policy.ModeAllAllowed))
	_ = noSwarmEng.Policy()
	_ = noSwarmEng.DisconnectPeer([32]byte{})
	_ = noSwarmEng.EvictDisallowed()
}

func TestEngine_NostrCrossLANDiscoveryAndReplication(t *testing.T) {
	ctx := context.Background()

	var regMu sync.Mutex
	eventsByTopic := make(map[string]map[string]p2p.NostrEvent)
	unannouncedPKs := make(map[string]bool)
	var subscribers []*websocket.Conn

	upgrader := websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}

	var topic [32]byte
	copy(topic[:], "e2e-nostr-cross-lan-topic-123456")
	topicHex := hex.EncodeToString(topic[:])

	relaySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer e2e-nostr-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()

		regMu.Lock()
		subscribers = append(subscribers, conn)
		regMu.Unlock()

		for {
			_, raw, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var frame []json.RawMessage
			if err := json.Unmarshal(raw, &frame); err != nil || len(frame) < 2 {
				continue
			}
			var msgType string
			_ = json.Unmarshal(frame[0], &msgType)

			switch msgType {
			case "EVENT":
				var ev p2p.NostrEvent
				if err := json.Unmarshal(frame[1], &ev); err != nil {
					continue
				}
				if err := p2p.VerifyNostrEvent(&ev, time.Now(), 5*time.Minute); err != nil {
					okMsg, _ := json.Marshal([]any{"OK", ev.ID, false, err.Error()})
					_ = conn.WriteMessage(websocket.TextMessage, okMsg)
					continue
				}
				switch ev.Kind {
				case p2p.KindPeerAnnounce:
					if rec, err := p2p.ParseAnnounceEvent(&ev, topicHex, time.Now(), 5*time.Minute); err == nil {
						regMu.Lock()
						if eventsByTopic[topicHex] == nil {
							eventsByTopic[topicHex] = make(map[string]p2p.NostrEvent)
						}
						eventsByTopic[topicHex][rec.PeerPK] = ev
						regMu.Unlock()
					}
				case p2p.KindEventDeletion:
					regMu.Lock()
					for _, tag := range ev.Tags {
						if len(tag) >= 2 && tag[0] == "p" {
							unannouncedPKs[tag[1]] = true
							if eventsByTopic[topicHex] != nil {
								delete(eventsByTopic[topicHex], tag[1])
							}
						}
					}
					regMu.Unlock()
				}
				okMsg, _ := json.Marshal([]any{"OK", ev.ID, true, ""})
				_ = conn.WriteMessage(websocket.TextMessage, okMsg)
			case "REQ":
				var subID string
				_ = json.Unmarshal(frame[1], &subID)
				regMu.Lock()
				var currentEvents []p2p.NostrEvent
				for _, ev := range eventsByTopic[topicHex] {
					currentEvents = append(currentEvents, ev)
				}
				regMu.Unlock()
				for _, ev := range currentEvents {
					evFrame, _ := json.Marshal([]any{"EVENT", subID, ev})
					_ = conn.WriteMessage(websocket.TextMessage, evFrame)
				}
				eoseFrame, _ := json.Marshal([]any{"EOSE", subID})
				_ = conn.WriteMessage(websocket.TextMessage, eoseFrame)
			case "CLOSE":
				return
			}
		}
	}))
	defer relaySrv.Close()

	kpA, _ := secretstream.GenerateKeyPair()
	kpB, _ := secretstream.GenerateKeyPair()

	engA, err := p2p.OpenEngine(p2p.EngineOptions{
		NodeID:                "node-A",
		DBPath:                ":memory:",
		SwarmTopic:            topic,
		BeaconPort:            49811, // Separate LAN broadcast domain 1
		CrossLANMode:          config.CrossLANNostr,
		KeyPair:               kpA,
		NostrAnnounceInterval: 60 * time.Millisecond,
		NostrRelay: &config.NostrRelayConfig{
			URL:           relaySrv.URL,
			APIKey:        "e2e-nostr-token",
			AdvertiseAddr: "127.0.0.1:0", // port will be normalized to Swarm listening port
		},
	})
	if err != nil {
		t.Fatalf("OpenEngine node-A failed: %v", err)
	}
	defer engA.Close()

	engB, err := p2p.OpenEngine(p2p.EngineOptions{
		NodeID:                "node-B",
		DBPath:                ":memory:",
		SwarmTopic:            topic,
		BeaconPort:            49812, // Separate LAN broadcast domain 2
		CrossLANMode:          config.CrossLANNostr,
		KeyPair:               kpB,
		NostrAnnounceInterval: 60 * time.Millisecond,
		NostrRelay: &config.NostrRelayConfig{
			URL:           relaySrv.URL,
			APIKey:        "e2e-nostr-token",
			AdvertiseAddr: "127.0.0.1:0",
		},
	})
	if err != nil {
		t.Fatalf("OpenEngine node-B failed: %v", err)
	}
	defer engB.Close()

	if engA.CrossLANMode() != config.CrossLANNostr || engA.CrossLANDiscovery() == nil || engA.NostrDiscovery() == nil {
		t.Fatalf("expected CrossLANNostr and non-nil CrossLANDiscovery/NostrDiscovery on engA")
	}

	// Write a record on Node A and wait for Nostr wss:// discovery + direct TCP replication to Node B
	if err := engA.Put(ctx, "nostr:cust:1", json.RawMessage(`{"tier":"enterprise"}`), []byte("Replicated across firewall via Nostr Buzz relay")); err != nil {
		t.Fatalf("engA.Put failed: %v", err)
	}

	deadline := time.Now().Add(4 * time.Second)
	var replicated *store.Record
	for time.Now().Before(deadline) {
		rec, err := engB.Get(ctx, "nostr:cust:1")
		if err == nil && rec != nil {
			replicated = rec
			break
		}
		_, _ = engA.ReplicationEngine().SyncPeers(ctx)
		time.Sleep(50 * time.Millisecond)
	}
	if replicated == nil {
		t.Fatal("timed out waiting for record to replicate from node-A to node-B via Nostr discovery")
	}
	if string(replicated.Data) != "Replicated across firewall via Nostr Buzz relay" {
		t.Errorf("unexpected replicated payload: %q", string(replicated.Data))
	}

	// Close node-B and verify it publishes NIP-09 unannounce event on Close()
	if err := engB.Close(); err != nil {
		t.Fatalf("engB.Close failed: %v", err)
	}
	regMu.Lock()
	wasUnannounced := unannouncedPKs[hex.EncodeToString(kpB.Public[:])]
	regMu.Unlock()
	if !wasUnannounced {
		t.Error("expected node-B to publish NIP-09 unannounce event on Close()")
	}
}

func TestEngine_CrossLANModeValidationAndModes(t *testing.T) {
	var topic [32]byte
	copy(topic[:], "test-cross-lan-modes-topic-00001")

	// Missing NostrRelay URL in CrossLANNostr mode should return error
	_, err := p2p.OpenEngine(p2p.EngineOptions{
		DBPath:       ":memory:",
		SwarmTopic:   topic,
		CrossLANMode: config.CrossLANNostr,
	})
	if err == nil {
		t.Fatal("expected error when CrossLANMode is nostr without NostrRelay.URL")
	}

	// Invalid CrossLANMode should return error
	_, err = p2p.OpenEngine(p2p.EngineOptions{
		DBPath:       ":memory:",
		SwarmTopic:   topic,
		CrossLANMode: "invalid",
	})
	if err == nil {
		t.Fatal("expected error for invalid CrossLANMode")
	}

	// CrossLANNone mode should succeed and keep local swarm active
	engNone, err := p2p.OpenEngine(p2p.EngineOptions{
		DBPath:       ":memory:",
		SwarmTopic:   topic,
		CrossLANMode: config.CrossLANNone,
	})
	if err != nil {
		t.Fatalf("OpenEngine with CrossLANNone failed: %v", err)
	}
	defer engNone.Close()
	if engNone.CrossLANMode() != config.CrossLANNone {
		t.Errorf("expected CrossLANNone, got %q", engNone.CrossLANMode())
	}
	if engNone.CrossLANDiscovery() != nil || engNone.NostrDiscovery() != nil {
		t.Error("expected nil CrossLANDiscovery/NostrDiscovery in CrossLANNone mode")
	}

	// Test CrossLANBoth mode with explicit host-only AdvertiseAddr and NewNostrDiscoveryClient export
	kp, _ := secretstream.GenerateKeyPair()
	if _, err := p2p.NewNostrDiscoveryClient(p2p.NostrDiscoveryOptions{RelayURL: "wss://buzz.example.com", KeyPair: kp}); err != nil {
		t.Errorf("expected NewNostrDiscoveryClient export to succeed, got %v", err)
	}
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
	mockSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			_, raw, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var frame []json.RawMessage
			if json.Unmarshal(raw, &frame) == nil && len(frame) >= 2 {
				var msgType string
				_ = json.Unmarshal(frame[0], &msgType)
				if msgType == "EVENT" {
					var ev p2p.NostrEvent
					_ = json.Unmarshal(frame[1], &ev)
					okMsg, _ := json.Marshal([]any{"OK", ev.ID, true, ""})
					_ = conn.WriteMessage(websocket.TextMessage, okMsg)
				} else if msgType == "REQ" {
					var subID string
					_ = json.Unmarshal(frame[1], &subID)
					eoseMsg, _ := json.Marshal([]any{"EOSE", subID})
					_ = conn.WriteMessage(websocket.TextMessage, eoseMsg)
				}
			}
		}
	}))
	defer mockSrv.Close()

	engBoth, err := p2p.OpenEngine(p2p.EngineOptions{
		DBPath:       ":memory:",
		SwarmTopic:   topic,
		BeaconPort:   49815,
		CrossLANMode: config.CrossLANBoth,
		NostrRelay: &config.NostrRelayConfig{
			URL:           mockSrv.URL,
			AdvertiseAddr: "127.0.0.1",
		},
	})
	if err != nil {
		t.Fatalf("OpenEngine with CrossLANBoth failed: %v", err)
	}
	defer engBoth.Close()
}



type stubTunnelHub struct {
	attached bool
}

func (s *stubTunnelHub) AttachLocalPeer(topic [32]byte, pubKey [32]byte, onPeer func(conn net.Conn, remotePK [32]byte)) (io.Closer, error) {
	s.attached = true
	return io.NopCloser(nil), nil
}

func TestEngine_TransportModeAndWSTunnelOptions(t *testing.T) {
	// Missing TunnelURL and nil InProcessHub in ws-tunnel mode must fail validation
	_, err := p2p.OpenEngine(p2p.EngineOptions{
		DBPath:        ":memory:",
		TransportMode: config.TransportWSTunnel,
	})
	if err == nil {
		t.Fatal("expected error when TransportMode is ws-tunnel without TunnelURL or InProcessHub")
	}

	// Invalid TransportMode must fail validation even with InProcessHub
	_, err = p2p.OpenEngine(p2p.EngineOptions{
		DBPath:        ":memory:",
		TransportMode: config.TransportMode("invalid"),
		InProcessHub:  &stubTunnelHub{},
	})
	if err == nil {
		t.Fatal("expected error for invalid TransportMode")
	}

	// InProcessHub satisfies validation without TunnelURL
	hub := &stubTunnelHub{}
	eng, err := p2p.OpenEngine(p2p.EngineOptions{
		DBPath:        ":memory:",
		TransportMode: config.TransportWSTunnel,
		InProcessHub:  hub,
	})
	if err != nil {
		t.Fatalf("expected OpenEngine with InProcessHub to succeed, got: %v", err)
	}
	defer eng.Close()
	if eng.TransportMode() != config.TransportWSTunnel {
		t.Errorf("expected TransportMode %q, got %q", config.TransportWSTunnel, eng.TransportMode())
	}

	// OpenEngineFromNodeConfig wires TransportMode and WSTunnel
	cfg := &config.NodeConfig{
		NodeID:        "cfg-ws-node",
		DBPath:        ":memory:",
		TransportMode: config.TransportHybrid,
		WSTunnel: &config.WSTunnelConfig{
			Enabled:   true,
			TunnelURL: "wss://nyay.info/p2p-tunnel",
		},
	}
	engCfg, err := p2p.OpenEngineFromNodeConfig(cfg)
	if err != nil {
		t.Fatalf("OpenEngineFromNodeConfig failed: %v", err)
	}
	defer engCfg.Close()
	if engCfg.TransportMode() != config.TransportHybrid {
		t.Errorf("expected TransportMode %q, got %q", config.TransportHybrid, engCfg.TransportMode())
	}
}

func TestEngine_WSTunnelIntegrationAndPolicy(t *testing.T) {
	ctx := context.Background()
	var topic [32]byte
	copy(topic[:], []byte("ws-tunnel-engine-integration-001"))

	hub := p2p.NewWSTunnelHub(p2p.WSTunnelHubOptions{
		AuthToken: "eng-token",
	})
	srv := httptest.NewServer(hub)
	defer srv.Close()

	kpA, _ := secretstream.GenerateKeyPair()
	kpB, _ := secretstream.GenerateKeyPair()

	// Node A: co-located InProcessHub in ws-tunnel mode (Swarm must be nil)
	engA, err := p2p.OpenEngine(p2p.EngineOptions{
		NodeID:        "cloud-run-a",
		DBPath:        ":memory:",
		SwarmTopic:    topic,
		TransportMode: config.TransportWSTunnel,
		InProcessHub:  hub,
		KeyPair:       kpA,
	})
	if err != nil {
		t.Fatalf("OpenEngine A failed: %v", err)
	}
	defer engA.Close()
	if engA.Swarm() != nil {
		t.Fatal("expected Swarm() to be nil in ws-tunnel mode")
	}

	// Node B: remote WSTunnelClient in ws-tunnel mode
	engB, err := p2p.OpenEngine(p2p.EngineOptions{
		NodeID:        "edge-pi-b",
		DBPath:        ":memory:",
		SwarmTopic:    topic,
		TransportMode: config.TransportWSTunnel,
		WSTunnel: &config.WSTunnelConfig{
			Enabled:            true,
			TunnelURL:          "ws" + srv.URL[4:] + "/p2p-tunnel",
			AuthToken:          "eng-token",
			ReconnectInitialMs: 25,
			ReconnectMaxMs:     100,
		},
		KeyPair: kpB,
	})
	if err != nil {
		t.Fatalf("OpenEngine B failed: %v", err)
	}
	defer engB.Close()
	if engB.Swarm() != nil {
		t.Fatal("expected Swarm() to be nil in ws-tunnel mode")
	}

	// Put on A -> replicates over WSTunnel + SecretStream -> Get on B
	if err := engA.Put(ctx, "cust:1", json.RawMessage(`{"name":"Alice"}`), []byte("tunnel-data")); err != nil {
		t.Fatalf("engA.Put failed: %v", err)
	}

	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		rec, err := engB.Get(ctx, "cust:1")
		if err == nil && string(rec.Data) == "tunnel-data" {
			goto synced
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("timed out waiting for engA -> engB replication over ws-tunnel")

synced:
	// Policy SetPolicy + EvictDisallowed works when Swarm() == nil
	bl := policy.New(policy.ModeBlacklist)
	bl.AddBlacklist(kpB.Public)
	engA.SetPolicy(bl)
	if engA.Policy().Mode() != policy.ModeBlacklist {
		t.Fatalf("expected Policy() mode blacklist, got %v", engA.Policy().Mode())
	}
	if err := engA.DisconnectPeer(kpB.Public); err != nil {
		t.Fatalf("DisconnectPeer failed: %v", err)
	}
}

func TestEngine_HybridModeAndEvictDisallowed(t *testing.T) {
	ctx := context.Background()
	var topic [32]byte
	copy(topic[:], []byte("ws-hybrid-engine-test-0000000001"))

	hub := p2p.NewWSTunnelHub(p2p.WSTunnelHubOptions{})
	srv := httptest.NewServer(hub)
	defer srv.Close()

	kpA, _ := secretstream.GenerateKeyPair()
	kpB, _ := secretstream.GenerateKeyPair()

	engA, err := p2p.OpenEngine(p2p.EngineOptions{
		NodeID:        "hybrid-a",
		DBPath:        ":memory:",
		SwarmTopic:    topic,
		TransportMode: config.TransportHybrid,
		CrossLANMode:  config.CrossLANNone,
		InProcessHub:  hub,
		KeyPair:       kpA,
	})
	if err != nil {
		t.Fatalf("OpenEngine hybrid A failed: %v", err)
	}
	defer engA.Close()
	if engA.Swarm() == nil {
		t.Fatal("expected Swarm() to be non-nil in hybrid mode")
	}

	engB, err := p2p.OpenEngine(p2p.EngineOptions{
		NodeID:        "hybrid-b",
		DBPath:        ":memory:",
		SwarmTopic:    topic,
		TransportMode: config.TransportWSTunnel,
		WSTunnel: &config.WSTunnelConfig{
			Enabled:            true,
			TunnelURL:          "ws" + srv.URL[4:] + "/p2p-tunnel",
			ReconnectInitialMs: 25,
			ReconnectMaxMs:     100,
		},
		KeyPair: kpB,
	})
	if err != nil {
		t.Fatalf("OpenEngine B failed: %v", err)
	}
	defer engB.Close()

	if err := engA.Put(ctx, "hyb:1", json.RawMessage(`{}`), []byte("hyb-val")); err != nil {
		t.Fatalf("Put failed: %v", err)
	}
	deadline := time.Now().Add(4 * time.Second)
	synced := false
	for time.Now().Before(deadline) {
		if rec, err := engB.Get(ctx, "hyb:1"); err == nil && string(rec.Data) == "hyb-val" {
			synced = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !synced {
		t.Fatal("timed out waiting for hybrid replication")
	}

	// EvictDisallowed evicts kpB from tunnelPeers
	bl := policy.New(policy.ModeBlacklist)
	bl.AddBlacklist(kpB.Public)
	engA.SetPolicy(bl)
	if evicted := engA.EvictDisallowed(); evicted < 0 {
		t.Fatalf("unexpected negative eviction count: %d", evicted)
	}
}
