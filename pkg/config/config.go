package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"go-pear/pkg/policy"
)

// CrossLANMode defines how a node discovers peers across LANs and firewalls.
type CrossLANMode string

const (
	// CrossLANDHT uses HyperDHT seed nodes (cmd/dht-seed) over UDP/TCP for cross-LAN discovery.
	CrossLANDHT CrossLANMode = "dht"
	// CrossLANNostr uses a Nostr wss:// relay (NIP-01/NIP-33/NIP-40/NIP-42) over HTTPS for cross-LAN discovery.
	CrossLANNostr CrossLANMode = "nostr"
	// CrossLANBoth enables both HyperDHT seed nodes and the Nostr wss:// relay concurrently.
	CrossLANBoth CrossLANMode = "both"
	// CrossLANNone disables cross-LAN discovery while keeping intra-LAN UDP beacon discovery active.
	CrossLANNone CrossLANMode = "none"

	// DefaultNostrAnnounceIntervalSec is the default interval in seconds between Nostr presence announcements.
	DefaultNostrAnnounceIntervalSec = 15
	// DefaultNostrTimeoutSec is the default WebSocket/HTTP operation timeout in seconds for the Nostr discovery client.
	DefaultNostrTimeoutSec = 10

	// DefaultWSPingIntervalSec is the default WebSocket keepalive ping interval in seconds.
	DefaultWSPingIntervalSec = 25
	// DefaultWSReconnectInitialMs is the default initial reconnect backoff in milliseconds.
	DefaultWSReconnectInitialMs = 500
	// DefaultWSReconnectMaxMs is the default maximum reconnect backoff in milliseconds.
	DefaultWSReconnectMaxMs = 30000
	// DefaultWSMaxFrameBytes is the default maximum WebSocket binary frame size (4 MiB).
	DefaultWSMaxFrameBytes = 4 * 1024 * 1024
)

// TransportMode defines how Hypercore/Changeset replication bytes are carried between peers.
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
type WSTunnelConfig struct {
	Enabled            bool     `json:"enabled" yaml:"enabled"`
	TunnelURL          string   `json:"tunnel_url" yaml:"tunnel_url"`
	FallbackURLs       []string `json:"fallback_urls,omitempty" yaml:"fallback_urls,omitempty"`
	AuthToken          string   `json:"auth_token,omitempty" yaml:"auth_token,omitempty"`
	UseNIP42Auth       bool     `json:"use_nip42_auth" yaml:"use_nip42_auth"`
	PingIntervalSec    int      `json:"ping_interval_sec,omitempty" yaml:"ping_interval_sec,omitempty"`
	ReconnectInitialMs int      `json:"reconnect_initial_ms,omitempty" yaml:"reconnect_initial_ms,omitempty"`
	ReconnectMaxMs     int      `json:"reconnect_max_ms,omitempty" yaml:"reconnect_max_ms,omitempty"`
	MaxFrameBytes      int      `json:"max_frame_bytes,omitempty" yaml:"max_frame_bytes,omitempty"`
}

// EffectivePingIntervalSec returns PingIntervalSec or DefaultWSPingIntervalSec if unset.
func (w *WSTunnelConfig) EffectivePingIntervalSec() int {
	if w == nil || w.PingIntervalSec <= 0 {
		return DefaultWSPingIntervalSec
	}
	return w.PingIntervalSec
}

// EffectiveReconnectInitialMs returns ReconnectInitialMs or DefaultWSReconnectInitialMs if unset.
func (w *WSTunnelConfig) EffectiveReconnectInitialMs() int {
	if w == nil || w.ReconnectInitialMs <= 0 {
		return DefaultWSReconnectInitialMs
	}
	return w.ReconnectInitialMs
}

// EffectiveReconnectMaxMs returns ReconnectMaxMs or DefaultWSReconnectMaxMs if unset.
func (w *WSTunnelConfig) EffectiveReconnectMaxMs() int {
	if w == nil || w.ReconnectMaxMs <= 0 {
		return DefaultWSReconnectMaxMs
	}
	return w.ReconnectMaxMs
}

// EffectiveMaxFrameBytes returns MaxFrameBytes or DefaultWSMaxFrameBytes if unset.
func (w *WSTunnelConfig) EffectiveMaxFrameBytes() int {
	if w == nil || w.MaxFrameBytes <= 0 {
		return DefaultWSMaxFrameBytes
	}
	return w.MaxFrameBytes
}

// NostrRelayConfig configures the Nostr wss:// peer discovery relay client.
type NostrRelayConfig struct {
	URL                 string   `json:"url" yaml:"url"`
	Relays              []string `json:"relays,omitempty" yaml:"relays,omitempty"`
	APIKey              string   `json:"api_key,omitempty" yaml:"api_key,omitempty"`
	AnnounceIntervalSec int      `json:"announce_interval_sec,omitempty" yaml:"announce_interval_sec,omitempty"`
	TimeoutSec          int      `json:"timeout_sec,omitempty" yaml:"timeout_sec,omitempty"`
	AdvertiseAddr       string   `json:"advertise_addr,omitempty" yaml:"advertise_addr,omitempty"`
	TLSSkipVerify       bool     `json:"tls_skip_verify,omitempty" yaml:"tls_skip_verify,omitempty"`
}

// EffectiveAnnounceIntervalSec returns the configured announce interval in seconds or DefaultNostrAnnounceIntervalSec if unset.
func (n *NostrRelayConfig) EffectiveAnnounceIntervalSec() int {
	if n == nil || n.AnnounceIntervalSec <= 0 {
		return DefaultNostrAnnounceIntervalSec
	}
	return n.AnnounceIntervalSec
}

// EffectiveTimeoutSec returns the configured operation timeout in seconds or DefaultNostrTimeoutSec if unset.
func (n *NostrRelayConfig) EffectiveTimeoutSec() int {
	if n == nil || n.TimeoutSec <= 0 {
		return DefaultNostrTimeoutSec
	}
	return n.TimeoutSec
}

// EffectiveRelayURLs returns the deduplicated list of configured Nostr relay URLs.
func (n *NostrRelayConfig) EffectiveRelayURLs() []string {
	if n == nil {
		return nil
	}
	var out []string
	seen := make(map[string]bool)
	add := func(raw string) {
		u := strings.TrimSpace(raw)
		if u != "" && !seen[u] {
			seen[u] = true
			out = append(out, u)
		}
	}
	add(n.URL)
	for _, r := range n.Relays {
		add(r)
	}
	return out
}

// NodeConfig defines the comprehensive node and replication configuration.
type NodeConfig struct {
	NodeID        string            `json:"node_id" yaml:"node_id"`
	SwarmTopic    string            `json:"swarm_topic" yaml:"swarm_topic"`
	SwarmPort     int               `json:"swarm_port" yaml:"swarm_port"`
	CrossLANMode  CrossLANMode      `json:"cross_lan_mode,omitempty" yaml:"cross_lan_mode,omitempty"`
	TransportMode TransportMode     `json:"transport_mode,omitempty" yaml:"transport_mode,omitempty"`
	Bootstrap     []string          `json:"bootstrap" yaml:"bootstrap"`
	PeerAddrs     []string          `json:"peer_addrs" yaml:"peer_addrs"`
	NostrRelay    *NostrRelayConfig `json:"nostr_relay,omitempty" yaml:"nostr_relay,omitempty"`
	WSTunnel      *WSTunnelConfig   `json:"ws_tunnel,omitempty" yaml:"ws_tunnel,omitempty"`
	DBPath        string            `json:"db_path" yaml:"db_path"`
	DefaultTable  string            `json:"default_table,omitempty" yaml:"default_table,omitempty"`
	IncludeTables []string          `json:"include_tables,omitempty" yaml:"include_tables,omitempty"`
	ExcludeTables []string          `json:"exclude_tables,omitempty" yaml:"exclude_tables,omitempty"`
	EnableWAL     bool              `json:"enable_wal" yaml:"enable_wal"`
	EnableCrypto  bool              `json:"enable_crypto" yaml:"enable_crypto"`
	AutoSync      bool              `json:"auto_sync" yaml:"auto_sync"`
	Replication   *policy.Config    `json:"replication,omitempty" yaml:"replication,omitempty"`
}

// EffectiveCrossLANMode returns the normalized CrossLANMode, defaulting to CrossLANDHT when empty.
func (c *NodeConfig) EffectiveCrossLANMode() CrossLANMode {
	if c == nil {
		return CrossLANDHT
	}
	mode := CrossLANMode(strings.ToLower(strings.TrimSpace(string(c.CrossLANMode))))
	if mode == "" {
		return CrossLANDHT
	}
	return mode
}

// EffectiveTransportMode returns the normalized TransportMode, defaulting to TransportSwarm when empty.
func (c *NodeConfig) EffectiveTransportMode() TransportMode {
	if c == nil {
		return TransportSwarm
	}
	mode := TransportMode(strings.ToLower(strings.TrimSpace(string(c.TransportMode))))
	if mode == "" {
		return TransportSwarm
	}
	return mode
}

// Validate checks that CrossLANMode, TransportMode, NostrRelayConfig, and WSTunnelConfig settings are valid and consistent.
func (c *NodeConfig) Validate() error {
	if c == nil {
		return nil
	}
	mode := c.EffectiveCrossLANMode()
	switch mode {
	case CrossLANDHT, CrossLANNone:
	case CrossLANNostr, CrossLANBoth:
		if c.NostrRelay == nil || len(c.NostrRelay.EffectiveRelayURLs()) == 0 {
			return errors.New("nostr_relay.url is required when cross_lan_mode is 'nostr' or 'both'")
		}
	default:
		return fmt.Errorf("invalid cross_lan_mode %q: must be one of 'dht', 'nostr', 'both', or 'none'", c.CrossLANMode)
	}

	tMode := c.EffectiveTransportMode()
	switch tMode {
	case TransportSwarm:
		return nil
	case TransportWSTunnel, TransportHybrid:
		if c.WSTunnel == nil || strings.TrimSpace(c.WSTunnel.TunnelURL) == "" {
			return errors.New("ws_tunnel.tunnel_url is required when transport_mode is 'ws-tunnel' or 'hybrid'")
		}
		return nil
	default:
		return fmt.Errorf("invalid transport_mode %q: must be one of 'swarm', 'ws-tunnel', or 'hybrid'", c.TransportMode)
	}
}

// LoadConfig parses a NodeConfig struct from an io.Reader stream containing JSON.
func LoadConfig(r io.Reader) (*NodeConfig, error) {
	var cfg NodeConfig
	dec := json.NewDecoder(r)
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("failed to decode node config JSON: %w", err)
	}
	return &cfg, nil
}

// LoadConfigFile reads and parses a JSON configuration file into a NodeConfig struct.
func LoadConfigFile(path string) (*NodeConfig, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("failed to open node config file %q: %w", path, err)
	}
	defer f.Close()

	return LoadConfig(f)
}

// BuildPolicy constructs a go-pear policy.ReplicationPolicy from the NodeConfig.
func (c *NodeConfig) BuildPolicy() (*policy.ReplicationPolicy, error) {
	if c == nil || c.Replication == nil {
		return policy.New(policy.ModeAllAllowed), nil
	}
	return policy.NewFromConfig(c.Replication)
}
