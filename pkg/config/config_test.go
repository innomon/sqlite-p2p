package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sqlite-p2p/pkg/config"
	"go-pear/pkg/policy"
)

func TestLoadConfigJSON(t *testing.T) {
	jsonStr := `{
		"node_id": "test-node",
		"swarm_topic": "test-topic",
		"swarm_port": 4001,
		"bootstrap": ["127.0.0.1:4000"],
		"peer_addrs": ["127.0.0.1:4002"],
		"db_path": "data/test.db",
		"enable_wal": true,
		"enable_crypto": false,
		"auto_sync": true,
		"replication": {
			"mode": "whitelist",
			"whitelist": ["1111111111111111111111111111111111111111111111111111111111111111"]
		}
	}`

	cfg, err := config.LoadConfig(strings.NewReader(jsonStr))
	if err != nil {
		t.Fatalf("LoadConfig failed: %v", err)
	}

	if cfg.NodeID != "test-node" {
		t.Errorf("expected node_id 'test-node', got %q", cfg.NodeID)
	}
	if cfg.SwarmTopic != "test-topic" {
		t.Errorf("expected swarm_topic 'test-topic', got %q", cfg.SwarmTopic)
	}
	if cfg.Replication == nil {
		t.Fatalf("expected replication config, got nil")
	}
	if cfg.Replication.Mode != "whitelist" {
		t.Errorf("expected replication mode 'whitelist', got %q", cfg.Replication.Mode)
	}

	pol, err := cfg.BuildPolicy()
	if err != nil {
		t.Fatalf("BuildPolicy failed: %v", err)
	}
	if pol.Mode() != policy.ModeWhitelist {
		t.Errorf("expected policy mode whitelist, got %v", pol.Mode())
	}
}

func TestLoadConfigFile(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "node.json")
	content := []byte(`{
		"node_id": "file-node",
		"swarm_topic": "file-topic",
		"replication": {
			"mode": "blacklist",
			"blacklist": ["2222222222222222222222222222222222222222222222222222222222222222"]
		}
	}`)
	if err := os.WriteFile(cfgPath, content, 0644); err != nil {
		t.Fatalf("failed to write temp config file: %v", err)
	}

	cfg, err := config.LoadConfigFile(cfgPath)
	if err != nil {
		t.Fatalf("LoadConfigFile failed: %v", err)
	}
	if cfg.NodeID != "file-node" {
		t.Errorf("expected node_id 'file-node', got %q", cfg.NodeID)
	}

	pol, err := cfg.BuildPolicy()
	if err != nil {
		t.Fatalf("BuildPolicy failed: %v", err)
	}
	if pol.Mode() != policy.ModeBlacklist {
		t.Errorf("expected policy mode blacklist, got %v", pol.Mode())
	}
}

func TestBuildPolicyNilAndDefault(t *testing.T) {
	var nilCfg *config.NodeConfig
	pol, err := nilCfg.BuildPolicy()
	if err != nil {
		t.Fatalf("expected no error for nil config, got: %v", err)
	}
	if pol.Mode() != policy.ModeAllAllowed {
		t.Errorf("expected default ModeAllAllowed, got %v", pol.Mode())
	}

	emptyCfg := &config.NodeConfig{NodeID: "empty"}
	pol, err = emptyCfg.BuildPolicy()
	if err != nil {
		t.Fatalf("expected no error for empty replication config, got: %v", err)
	}
	if pol.Mode() != policy.ModeAllAllowed {
		t.Errorf("expected default ModeAllAllowed, got %v", pol.Mode())
	}
}

func TestBuildPolicyInvalidHexKey(t *testing.T) {
	cfg := &config.NodeConfig{
		Replication: &policy.Config{
			Mode:      "whitelist",
			Whitelist: []string{"invalid-hex-key"},
		},
	}
	_, err := cfg.BuildPolicy()
	if err == nil {
		t.Fatal("expected error for invalid hex key in whitelist, got nil")
	}
}

func TestLoadConfigFileMissing(t *testing.T) {
	_, err := config.LoadConfigFile("/nonexistent/file/path.json")
	if err == nil {
		t.Fatal("expected error reading non-existent file, got nil")
	}
}

func TestCrossLANModeAndNostrRelayConfig(t *testing.T) {
	jsonStr := `{
		"node_id": "nostr-node",
		"swarm_topic": "nostr-topic",
		"cross_lan_mode": "nostr",
		"nostr_relay": {
			"url": "wss://buzz.example.com",
			"relays": ["wss://buzz.example.com", "wss://backup.buzz.example.com"],
			"api_key": "secret-token-123",
			"announce_interval_sec": 20,
			"timeout_sec": 8,
			"advertise_addr": "203.0.113.10:49737",
			"tls_skip_verify": true
		}
	}`

	cfg, err := config.LoadConfig(strings.NewReader(jsonStr))
	if err != nil {
		t.Fatalf("LoadConfig failed: %v", err)
	}

	if cfg.EffectiveCrossLANMode() != config.CrossLANNostr {
		t.Errorf("expected EffectiveCrossLANMode %q, got %q", config.CrossLANNostr, cfg.EffectiveCrossLANMode())
	}
	if cfg.NostrRelay == nil {
		t.Fatal("expected non-nil NostrRelay config")
	}
	if cfg.NostrRelay.URL != "wss://buzz.example.com" {
		t.Errorf("expected URL 'wss://buzz.example.com', got %q", cfg.NostrRelay.URL)
	}
	urls := cfg.NostrRelay.EffectiveRelayURLs()
	if len(urls) != 2 || urls[0] != "wss://buzz.example.com" || urls[1] != "wss://backup.buzz.example.com" {
		t.Errorf("unexpected EffectiveRelayURLs: %v", urls)
	}
	if cfg.NostrRelay.APIKey != "secret-token-123" {
		t.Errorf("expected APIKey 'secret-token-123', got %q", cfg.NostrRelay.APIKey)
	}
	if cfg.NostrRelay.EffectiveAnnounceIntervalSec() != 20 {
		t.Errorf("expected announce_interval_sec 20, got %d", cfg.NostrRelay.EffectiveAnnounceIntervalSec())
	}
	if cfg.NostrRelay.EffectiveTimeoutSec() != 8 {
		t.Errorf("expected timeout_sec 8, got %d", cfg.NostrRelay.EffectiveTimeoutSec())
	}
	if cfg.NostrRelay.AdvertiseAddr != "203.0.113.10:49737" {
		t.Errorf("expected advertise_addr '203.0.113.10:49737', got %q", cfg.NostrRelay.AdvertiseAddr)
	}
	if !cfg.NostrRelay.TLSSkipVerify {
		t.Errorf("expected tls_skip_verify true")
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected valid config, got error: %v", err)
	}
}

func TestCrossLANModeDefaultsAndValidation(t *testing.T) {
	// Default mode when empty is "dht"
	var nilCfg *config.NodeConfig
	if nilCfg.EffectiveCrossLANMode() != config.CrossLANDHT {
		t.Errorf("expected nil config EffectiveCrossLANMode %q, got %q", config.CrossLANDHT, nilCfg.EffectiveCrossLANMode())
	}
	if err := nilCfg.Validate(); err != nil {
		t.Errorf("expected nil config Validate nil, got %v", err)
	}

	emptyCfg := &config.NodeConfig{}
	if emptyCfg.EffectiveCrossLANMode() != config.CrossLANDHT {
		t.Errorf("expected empty config EffectiveCrossLANMode %q, got %q", config.CrossLANDHT, emptyCfg.EffectiveCrossLANMode())
	}

	// Default announce interval & timeout on NostrRelayConfig
	var nilNostr *config.NostrRelayConfig
	if nilNostr.EffectiveAnnounceIntervalSec() != config.DefaultNostrAnnounceIntervalSec {
		t.Errorf("expected default announce interval %d, got %d", config.DefaultNostrAnnounceIntervalSec, nilNostr.EffectiveAnnounceIntervalSec())
	}
	if nilNostr.EffectiveTimeoutSec() != config.DefaultNostrTimeoutSec {
		t.Errorf("expected default timeout %d, got %d", config.DefaultNostrTimeoutSec, nilNostr.EffectiveTimeoutSec())
	}
	if nilNostr.EffectiveRelayURLs() != nil {
		t.Errorf("expected nil relay URLs for nil NostrRelayConfig")
	}

	// Invalid mode
	badMode := &config.NodeConfig{CrossLANMode: "invalid-mode"}
	if err := badMode.Validate(); err == nil {
		t.Fatal("expected validation error for invalid cross_lan_mode")
	}

	// Nostr or Both mode without URL should fail validation
	missingURL := &config.NodeConfig{CrossLANMode: config.CrossLANNostr}
	if err := missingURL.Validate(); err == nil {
		t.Fatal("expected validation error when cross_lan_mode is nostr but nostr_relay.url is empty")
	}

	bothValid := &config.NodeConfig{
		CrossLANMode: config.CrossLANBoth,
		NostrRelay:   &config.NostrRelayConfig{URL: "wss://buzz.example.com"},
	}
	if err := bothValid.Validate(); err != nil {
		t.Fatalf("expected valid 'both' mode config, got: %v", err)
	}

	noneValid := &config.NodeConfig{CrossLANMode: config.CrossLANNone}
	if err := noneValid.Validate(); err != nil {
		t.Fatalf("expected valid 'none' mode config, got: %v", err)
	}
}


func TestTransportModeAndWSTunnelConfig(t *testing.T) {
	jsonStr := `{
		"node_id": "edge-pi4",
		"swarm_topic": "test-topic",
		"transport_mode": "ws-tunnel",
		"ws_tunnel": {
			"enabled": true,
			"tunnel_url": "wss://nyay.info/p2p-tunnel",
			"fallback_urls": ["wss://backup.nyay.info/p2p-tunnel"],
			"auth_token": "bearer-secret",
			"use_nip42_auth": true,
			"ping_interval_sec": 20,
			"reconnect_initial_ms": 250,
			"reconnect_max_ms": 15000,
			"max_frame_bytes": 1048576
		}
	}`

	cfg, err := config.LoadConfig(strings.NewReader(jsonStr))
	if err != nil {
		t.Fatalf("LoadConfig failed: %v", err)
	}
	if cfg.EffectiveTransportMode() != config.TransportWSTunnel {
		t.Errorf("expected EffectiveTransportMode %q, got %q", config.TransportWSTunnel, cfg.EffectiveTransportMode())
	}
	if cfg.WSTunnel == nil {
		t.Fatal("expected non-nil WSTunnel config")
	}
	if !cfg.WSTunnel.Enabled || cfg.WSTunnel.TunnelURL != "wss://nyay.info/p2p-tunnel" {
		t.Errorf("unexpected WSTunnel config: %+v", cfg.WSTunnel)
	}
	if len(cfg.WSTunnel.FallbackURLs) != 1 || cfg.WSTunnel.FallbackURLs[0] != "wss://backup.nyay.info/p2p-tunnel" {
		t.Errorf("unexpected FallbackURLs: %v", cfg.WSTunnel.FallbackURLs)
	}
	if cfg.WSTunnel.AuthToken != "bearer-secret" || !cfg.WSTunnel.UseNIP42Auth {
		t.Errorf("unexpected auth settings: %+v", cfg.WSTunnel)
	}
	if cfg.WSTunnel.EffectivePingIntervalSec() != 20 {
		t.Errorf("expected PingIntervalSec 20, got %d", cfg.WSTunnel.EffectivePingIntervalSec())
	}
	if cfg.WSTunnel.EffectiveReconnectInitialMs() != 250 {
		t.Errorf("expected ReconnectInitialMs 250, got %d", cfg.WSTunnel.EffectiveReconnectInitialMs())
	}
	if cfg.WSTunnel.EffectiveReconnectMaxMs() != 15000 {
		t.Errorf("expected ReconnectMaxMs 15000, got %d", cfg.WSTunnel.EffectiveReconnectMaxMs())
	}
	if cfg.WSTunnel.EffectiveMaxFrameBytes() != 1048576 {
		t.Errorf("expected MaxFrameBytes 1048576, got %d", cfg.WSTunnel.EffectiveMaxFrameBytes())
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected valid ws-tunnel config, got: %v", err)
	}
}

func TestTransportModeDefaultsAndValidation(t *testing.T) {
	var nilCfg *config.NodeConfig
	if nilCfg.EffectiveTransportMode() != config.TransportSwarm {
		t.Errorf("expected nil config EffectiveTransportMode %q, got %q", config.TransportSwarm, nilCfg.EffectiveTransportMode())
	}

	emptyCfg := &config.NodeConfig{}
	if emptyCfg.EffectiveTransportMode() != config.TransportSwarm {
		t.Errorf("expected empty config EffectiveTransportMode %q, got %q", config.TransportSwarm, emptyCfg.EffectiveTransportMode())
	}
	if err := emptyCfg.Validate(); err != nil {
		t.Fatalf("expected empty config to be valid, got: %v", err)
	}

	var nilWS *config.WSTunnelConfig
	if nilWS.EffectivePingIntervalSec() != config.DefaultWSPingIntervalSec {
		t.Errorf("expected default ping %d, got %d", config.DefaultWSPingIntervalSec, nilWS.EffectivePingIntervalSec())
	}
	if nilWS.EffectiveReconnectInitialMs() != config.DefaultWSReconnectInitialMs {
		t.Errorf("expected default reconnect initial %d, got %d", config.DefaultWSReconnectInitialMs, nilWS.EffectiveReconnectInitialMs())
	}
	if nilWS.EffectiveReconnectMaxMs() != config.DefaultWSReconnectMaxMs {
		t.Errorf("expected default reconnect max %d, got %d", config.DefaultWSReconnectMaxMs, nilWS.EffectiveReconnectMaxMs())
	}
	if nilWS.EffectiveMaxFrameBytes() != config.DefaultWSMaxFrameBytes {
		t.Errorf("expected default max frame bytes %d, got %d", config.DefaultWSMaxFrameBytes, nilWS.EffectiveMaxFrameBytes())
	}

	// Normalization
	upper := &config.NodeConfig{TransportMode: "  HYBRID  ", WSTunnel: &config.WSTunnelConfig{TunnelURL: "wss://nyay.info/p2p-tunnel"}}
	if upper.EffectiveTransportMode() != config.TransportHybrid {
		t.Errorf("expected normalized hybrid, got %q", upper.EffectiveTransportMode())
	}
	if err := upper.Validate(); err != nil {
		t.Fatalf("expected valid hybrid config, got: %v", err)
	}

	// Invalid mode
	badMode := &config.NodeConfig{TransportMode: "carrier-pigeon"}
	if err := badMode.Validate(); err == nil {
		t.Fatal("expected validation error for invalid transport_mode")
	}

	// Missing TunnelURL in ws-tunnel or hybrid
	missingTunnel := &config.NodeConfig{TransportMode: config.TransportWSTunnel}
	if err := missingTunnel.Validate(); err == nil {
		t.Fatal("expected validation error when transport_mode is ws-tunnel and ws_tunnel.tunnel_url is empty")
	}
	missingHybridURL := &config.NodeConfig{TransportMode: config.TransportHybrid, WSTunnel: &config.WSTunnelConfig{}}
	if err := missingHybridURL.Validate(); err == nil {
		t.Fatal("expected validation error when transport_mode is hybrid and ws_tunnel.tunnel_url is empty")
	}
}
