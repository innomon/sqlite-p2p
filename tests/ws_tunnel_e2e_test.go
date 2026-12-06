package tests

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go-pear/pkg/policy"
	"go-pear/pkg/secretstream"
	"sqlite-p2p/pkg/config"
	"sqlite-p2p/pkg/p2p"
)

func waitUntil(t *testing.T, timeout time.Duration, msg string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", msg)
}

func TestWSTunnelE2E_RelationalAndKVSync(t *testing.T) {
	ctx := context.Background()
	var topic [32]byte
	copy(topic[:], []byte("e2e-ws-tunnel-relational-kv-0001"))

	hub := p2p.NewWSTunnelHub(p2p.WSTunnelHubOptions{AuthToken: "e2e-token"})
	srv := httptest.NewServer(hub)
	defer srv.Close()
	wsURL := "ws" + srv.URL[4:] + "/p2p-tunnel"

	kpA, _ := secretstream.GenerateKeyPair()
	kpB, _ := secretstream.GenerateKeyPair()

	dirA := t.TempDir()
	dirB := t.TempDir()

	engA, err := p2p.OpenEngine(p2p.EngineOptions{
		NodeID:        "e2e-a",
		DBPath:        filepath.Join(dirA, "a.db"),
		EnableWAL:     true,
		CDCInterval:   50 * time.Millisecond,
		SwarmTopic:    topic,
		TransportMode: config.TransportWSTunnel,
		WSTunnel: &config.WSTunnelConfig{
			Enabled:            true,
			TunnelURL:          wsURL,
			AuthToken:          "e2e-token",
			ReconnectInitialMs: 25,
			ReconnectMaxMs:     100,
		},
		KeyPair: kpA,
	})
	if err != nil {
		t.Fatalf("OpenEngine A failed: %v", err)
	}
	defer engA.Close()

	engB, err := p2p.OpenEngine(p2p.EngineOptions{
		NodeID:        "e2e-b",
		DBPath:        filepath.Join(dirB, "b.db"),
		EnableWAL:     true,
		CDCInterval:   50 * time.Millisecond,
		SwarmTopic:    topic,
		TransportMode: config.TransportWSTunnel,
		WSTunnel: &config.WSTunnelConfig{
			Enabled:            true,
			TunnelURL:          wsURL,
			AuthToken:          "e2e-token",
			ReconnectInitialMs: 25,
			ReconnectMaxMs:     100,
		},
		KeyPair: kpB,
	})
	if err != nil {
		t.Fatalf("OpenEngine B failed: %v", err)
	}
	defer engB.Close()

	if engA.Swarm() != nil || engB.Swarm() != nil {
		t.Fatal("expected Swarm to be disabled in ws-tunnel mode")
	}

	// KV write on A
	if err := engA.Put(ctx, "kv:1", json.RawMessage(`{"role":"edge"}`), []byte("kv-value")); err != nil {
		t.Fatalf("engA.Put failed: %v", err)
	}
	// Relational table write on B
	if _, err := engB.DB().ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS orders (id TEXT PRIMARY KEY, status TEXT, total REAL);
		INSERT INTO orders (id, status, total) VALUES ('ord:42', 'PAID', 199.5);
	`); err != nil {
		t.Fatalf("engB relational SQL failed: %v", err)
	}
	_, _ = engB.DrainCDCOutbox(ctx)

	waitUntil(t, 5*time.Second, "KV sync A -> B", func() bool {
		rec, err := engB.Get(ctx, "kv:1")
		return err == nil && string(rec.Data) == "kv-value"
	})
	waitUntil(t, 5*time.Second, "Relational sync B -> A", func() bool {
		var status string
		err := engA.DB().QueryRowContext(ctx, `SELECT status FROM orders WHERE id = 'ord:42'`).Scan(&status)
		return err == nil && status == "PAID"
	})
}

func TestWSTunnelE2E_InProcessLWWReconnectAndColdStart(t *testing.T) {
	ctx := context.Background()
	var topic [32]byte
	copy(topic[:], []byte("e2e-ws-tunnel-cold-start-0000002"))

	hub := p2p.NewWSTunnelHub(p2p.WSTunnelHubOptions{})
	srv := httptest.NewServer(hub)
	defer srv.Close()
	wsURL := "ws" + srv.URL[4:] + "/p2p-tunnel"

	kpCloud, _ := secretstream.GenerateKeyPair()
	kpEdge, _ := secretstream.GenerateKeyPair()

	cloudDir := t.TempDir()
	edgeDir := t.TempDir()

	// Cloud Run co-located node via InProcessHub
	cloudEng, err := p2p.OpenEngine(p2p.EngineOptions{
		NodeID:        "cloud-run",
		DBPath:        filepath.Join(cloudDir, "cloud.db"),
		EnableWAL:     true,
		CDCInterval:   50 * time.Millisecond,
		SwarmTopic:    topic,
		TransportMode: config.TransportWSTunnel,
		InProcessHub:  hub,
		KeyPair:       kpCloud,
	})
	if err != nil {
		t.Fatalf("OpenEngine cloud failed: %v", err)
	}

	// Edge Raspberry Pi node via WSTunnelClient
	edgeEng, err := p2p.OpenEngine(p2p.EngineOptions{
		NodeID:        "edge-pi4",
		DBPath:        filepath.Join(edgeDir, "edge.db"),
		EnableWAL:     true,
		CDCInterval:   50 * time.Millisecond,
		SwarmTopic:    topic,
		TransportMode: config.TransportWSTunnel,
		WSTunnel: &config.WSTunnelConfig{
			Enabled:            true,
			TunnelURL:          wsURL,
			ReconnectInitialMs: 25,
			ReconnectMaxMs:     100,
		},
		KeyPair: kpEdge,
	})
	if err != nil {
		_ = cloudEng.Close()
		t.Fatalf("OpenEngine edge failed: %v", err)
	}
	defer edgeEng.Close()

	// Bidirectional sync + LWW newer write wins
	_ = cloudEng.Put(ctx, "lww:key", json.RawMessage(`{"v":1}`), []byte("older"))
	time.Sleep(20 * time.Millisecond)
	_ = edgeEng.Put(ctx, "lww:key", json.RawMessage(`{"v":2}`), []byte("newer"))

	waitUntil(t, 5*time.Second, "LWW convergence on cloudEng", func() bool {
		rec, err := cloudEng.Get(ctx, "lww:key")
		return err == nil && string(rec.Data) == "newer"
	})

	// Simulate Cloud Run cold start: close cloudEng, wipe cloudDir, write on edge while down, restart cloudEng
	_ = cloudEng.Close()
	_ = os.RemoveAll(cloudDir)
	_ = os.MkdirAll(cloudDir, 0755)

	if err := edgeEng.Put(ctx, "edge:while-down", json.RawMessage(`{}`), []byte("recovered-after-cold-start")); err != nil {
		t.Fatalf("edgeEng.Put while cloud down failed: %v", err)
	}

	cloudEng2, err := p2p.OpenEngine(p2p.EngineOptions{
		NodeID:        "cloud-run",
		DBPath:        filepath.Join(cloudDir, "cloud.db"),
		EnableWAL:     true,
		CDCInterval:   50 * time.Millisecond,
		SwarmTopic:    topic,
		TransportMode: config.TransportWSTunnel,
		InProcessHub:  hub,
		KeyPair:       kpCloud,
	})
	if err != nil {
		t.Fatalf("OpenEngine cloud2 failed: %v", err)
	}
	defer cloudEng2.Close()

	waitUntil(t, 5*time.Second, "cold-start state recovery on cloudEng2", func() bool {
		rec1, err1 := cloudEng2.Get(ctx, "lww:key")
		rec2, err2 := cloudEng2.Get(ctx, "edge:while-down")
		return err1 == nil && string(rec1.Data) == "newer" &&
			err2 == nil && string(rec2.Data) == "recovered-after-cold-start"
	})
}

func TestWSTunnelE2E_UnauthorizedAndBlacklistedRejection(t *testing.T) {
	ctx := context.Background()
	var topic [32]byte
	copy(topic[:], []byte("e2e-ws-tunnel-auth-reject-000003"))

	hub := p2p.NewWSTunnelHub(p2p.WSTunnelHubOptions{AuthToken: "valid-token"})
	srv := httptest.NewServer(hub)
	defer srv.Close()
	wsURL := "ws" + srv.URL[4:] + "/p2p-tunnel"

	kpHost, _ := secretstream.GenerateKeyPair()
	kpBadPeer, _ := secretstream.GenerateKeyPair()

	pol := policy.New(policy.ModeBlacklist)
	pol.AddBlacklist(kpBadPeer.Public)

	hostEng, err := p2p.OpenEngine(p2p.EngineOptions{
		NodeID:        "host-gated",
		DBPath:        ":memory:",
		SwarmTopic:    topic,
		TransportMode: config.TransportWSTunnel,
		InProcessHub:  hub,
		KeyPair:       kpHost,
		Policy:        pol,
	})
	if err != nil {
		t.Fatalf("OpenEngine host failed: %v", err)
	}
	defer hostEng.Close()

	// Peer with valid token but blacklisted PeerPubKey must not receive data
	blacklistedEng, err := p2p.OpenEngine(p2p.EngineOptions{
		NodeID:        "blacklisted-peer",
		DBPath:        ":memory:",
		SwarmTopic:    topic,
		TransportMode: config.TransportWSTunnel,
		WSTunnel: &config.WSTunnelConfig{
			Enabled:            true,
			TunnelURL:          wsURL,
			AuthToken:          "valid-token",
			ReconnectInitialMs: 30,
			ReconnectMaxMs:     100,
		},
		KeyPair: kpBadPeer,
	})
	if err != nil {
		t.Fatalf("OpenEngine blacklistedEng failed: %v", err)
	}
	defer blacklistedEng.Close()

	// Peer with wrong Bearer token must also not receive data
	kpWrongTok, _ := secretstream.GenerateKeyPair()
	badTokenEng, err := p2p.OpenEngine(p2p.EngineOptions{
		NodeID:        "wrong-token-peer",
		DBPath:        ":memory:",
		SwarmTopic:    topic,
		TransportMode: config.TransportWSTunnel,
		WSTunnel: &config.WSTunnelConfig{
			Enabled:            true,
			TunnelURL:          wsURL,
			AuthToken:          "wrong-token",
			ReconnectInitialMs: 30,
			ReconnectMaxMs:     100,
		},
		KeyPair: kpWrongTok,
	})
	if err != nil {
		t.Fatalf("OpenEngine badTokenEng failed: %v", err)
	}
	defer badTokenEng.Close()

	_ = hostEng.Put(ctx, "secret:1", json.RawMessage(`{}`), []byte("top-secret"))
	time.Sleep(400 * time.Millisecond)

	if _, err := blacklistedEng.Get(ctx, "secret:1"); err == nil {
		t.Fatal("blacklisted peer should not have received secret:1")
	}
	if _, err := badTokenEng.Get(ctx, "secret:1"); err == nil {
		t.Fatal("wrong-token peer should not have received secret:1")
	}
}
