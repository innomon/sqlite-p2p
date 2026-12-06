package p2p

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"go-pear/pkg/hyperswarm"
	"go-pear/pkg/policy"
	"go-pear/pkg/secretstream"
	"sqlite-p2p/internal/crypto"
	internalp2p "sqlite-p2p/internal/p2p"
	"sqlite-p2p/internal/store"
	"sqlite-p2p/pkg/config"
)

// WSTunnelHub is an embeddable WebSocket binary frame broker for /p2p-tunnel/{swarm_topic_hex}.
type WSTunnelHub = internalp2p.WSTunnelHub

// WSTunnelHubOptions configures an embeddable WSTunnelHub server broker.
type WSTunnelHubOptions = internalp2p.WSTunnelHubOptions

// NewWSTunnelHub creates a new embeddable WSTunnelHub instance.
func NewWSTunnelHub(opts WSTunnelHubOptions) *WSTunnelHub {
	return internalp2p.NewWSTunnelHub(opts)
}

// TunnelHub allows a co-located server (e.g., Cloud Run binary hosting Buzz Relay)
// to attach an Engine directly in-memory without opening an external WebSocket.
type TunnelHub interface {
	AttachLocalPeer(topic [32]byte, pubKey [32]byte, onPeer func(conn net.Conn, remotePK [32]byte)) (io.Closer, error)
}

// EngineOptions configures the decentralized sqlite-p2p engine.
type EngineOptions struct {
	NodeID                string
	DBPath                string
	DB                    *sql.DB
	DefaultTable          string
	IncludeTables         []string
	ExcludeTables         []string
	CDCInterval           time.Duration
	EnableWAL             bool
	EnableCrypto          bool
	SwarmTopic            [32]byte
	SwarmPort             int
	BeaconPort            int
	CrossLANMode          config.CrossLANMode
	TransportMode         config.TransportMode
	Bootstrap             []string
	NostrRelay            *config.NostrRelayConfig
	WSTunnel              *config.WSTunnelConfig
	InProcessHub          TunnelHub
	NostrAnnounceInterval time.Duration
	KeyPair               *secretstream.KeyPair
	Policy                *policy.ReplicationPolicy
	KeyRegistry           *crypto.KeyRegistry
	Logger                *slog.Logger
}

func resolveAdvertiseEndpoint(advertiseAddr, fallbackDHTAddr string, actualPort int) string {
	addr := strings.TrimSpace(advertiseAddr)
	if addr == "" {
		return fallbackDHTAddr
	}
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return internalp2p.NormalizeDHTAddr(net.JoinHostPort(addr, strconv.Itoa(actualPort)))
	}
	if portStr == "" || portStr == "0" {
		return internalp2p.NormalizeDHTAddr(net.JoinHostPort(host, strconv.Itoa(actualPort)))
	}
	return internalp2p.NormalizeDHTAddr(addr)
}

// Engine encapsulates the pure Go SQLite storage, cryptographic security,
// and Pear/Holepunch P2P replication mesh.
type Engine struct {
	db             *sql.DB
	ownsDB         bool
	repo           *store.Repository
	tracker        *store.ChangesetTracker
	replEngine     *internalp2p.ReplicationEngine
	feed           *internalp2p.ChangesetFeed
	replicator     *internalp2p.Replicator
	swarm          *internalp2p.SwarmManager
	wsClient       *internalp2p.WSTunnelClient
	inprocCloser   io.Closer
	keyPair        *secretstream.KeyPair
	crossLANDisc   internalp2p.CrossLANDiscoveryClient
	nostrDiscovery *internalp2p.NostrDiscoveryClient
	crossLANMode   config.CrossLANMode
	transportMode  config.TransportMode
	policy         *policy.ReplicationPolicy
	keys           *crypto.KeyRegistry
	beaconCancel   context.CancelFunc
	logger         *slog.Logger
	tunnelMu       sync.Mutex
	tunnelPeers    map[[32]byte]*secretstream.Conn
	mu             sync.RWMutex
}

// OpenEngine initializes and returns an Engine instance.
func OpenEngine(opts EngineOptions) (*Engine, error) {
	var db *sql.DB
	var ownsDB bool
	var err error

	if opts.DB != nil {
		db = opts.DB
		ownsDB = false
	} else {
		if opts.DBPath == "" {
			return nil, errors.New("either DB or DBPath must be provided")
		}
		db, err = store.OpenDB(opts.DBPath, opts.EnableWAL)
		if err != nil {
			return nil, fmt.Errorf("failed to open database: %w", err)
		}
		ownsDB = true
	}

	keys := opts.KeyRegistry
	if keys == nil && opts.EnableCrypto {
		keys, err = crypto.NewKeyRegistry(db)
		if err != nil {
			if ownsDB {
				_ = db.Close()
			}
			return nil, fmt.Errorf("failed to initialize key registry: %w", err)
		}
	}

	repo := store.NewRepositoryWithTable(db, opts.DefaultTable)
	if keys != nil {
		repo.SetKeyRegistry(keys)
	}

	tracker := store.NewChangesetTracker(repo)

	modeCfg := &config.NodeConfig{
		CrossLANMode:  opts.CrossLANMode,
		TransportMode: opts.TransportMode,
		NostrRelay:    opts.NostrRelay,
		WSTunnel:      opts.WSTunnel,
	}
	if opts.InProcessHub != nil && (modeCfg.WSTunnel == nil || strings.TrimSpace(modeCfg.WSTunnel.TunnelURL) == "") {
		// InProcessHub satisfies tunnel endpoint requirement without an external URL.
		modeCfg.WSTunnel = &config.WSTunnelConfig{Enabled: true, TunnelURL: "inproc://hub"}
	}
	if err := modeCfg.Validate(); err != nil {
		if ownsDB {
			_ = db.Close()
		}
		return nil, err
	}
	crossMode := modeCfg.EffectiveCrossLANMode()
	transportMode := modeCfg.EffectiveTransportMode()

	engine := &Engine{
		db:            db,
		ownsDB:        ownsDB,
		repo:          repo,
		tracker:       tracker,
		keys:          keys,
		logger:        opts.Logger,
		policy:        opts.Policy,
		crossLANMode:  crossMode,
		transportMode: transportMode,
		tunnelPeers:   make(map[[32]byte]*secretstream.Conn),
	}

	// Initialize P2P replication if a cluster topic is specified
	if opts.SwarmTopic != [32]byte{} {
		topicHex := hex.EncodeToString(opts.SwarmTopic[:])
		beaconPort := opts.BeaconPort
		if beaconPort <= 0 {
			beaconPort = internalp2p.DefaultBeaconPort
		}

		var effectiveBootstrap []string
		if crossMode == config.CrossLANDHT || crossMode == config.CrossLANBoth {
			effectiveBootstrap = append(effectiveBootstrap, opts.Bootstrap...)
		}

		// Intra-LAN discovery is ALWAYS enabled: auto-discover existing local LAN peer via UDP beacon if no bootstrap set
		if len(effectiveBootstrap) == 0 {
			discCtx, discCancel := context.WithTimeout(context.Background(), 750*time.Millisecond)
			lanPeer, err := internalp2p.DiscoverLANBootstrap(discCtx, "sqlite-p2p", topicHex, beaconPort, 600*time.Millisecond)
			discCancel()
			if err == nil && lanPeer != "" {
				effectiveBootstrap = append(effectiveBootstrap, lanPeer)
			}
		}

		feedDir := ""
		if opts.DBPath != ":memory:" && opts.DBPath != "" {
			feedDir = opts.DBPath + ".hypercore"
		}
		feed, err := internalp2p.NewChangesetFeed(feedDir)
		if err != nil {
			if ownsDB {
				_ = db.Close()
			}
			return nil, fmt.Errorf("failed to initialize changeset feed: %w", err)
		}

		replicator := internalp2p.NewReplicator(feed, nil)
		if opts.Logger != nil {
			replicator.SetLogger(opts.Logger)
		}

		replEngine := internalp2p.NewReplicationEngine(repo, feed, replicator)
		replEngine.SetTableFilters(opts.IncludeTables, opts.ExcludeTables)
		if opts.Logger != nil {
			replEngine.SetLogger(opts.Logger)
		}

		replicator.SetHandler(func(cs *store.Changeset) error {
			return replEngine.ApplyRemoteChangeset(context.Background(), cs)
		})

		// Backfill/seed any existing records from all discovered SQLite tables into changeset feed
		_, _ = replEngine.SeedFromRepository(context.Background())
		replEngine.StartCDCPoller(opts.CDCInterval)

		kp := opts.KeyPair
		if kp == nil {
			kp, err = secretstream.GenerateKeyPair()
			if err != nil {
				replEngine.StopCDCPoller()
				if ownsDB {
					_ = db.Close()
				}
				return nil, fmt.Errorf("failed to generate keypair: %w", err)
			}
		}
		engine.keyPair = kp

		if transportMode != config.TransportWSTunnel {
			swarmMgr, err := internalp2p.NewSwarmManager(internalp2p.SwarmManagerOptions{
				Port:      opts.SwarmPort,
				Bootstrap: effectiveBootstrap,
				KeyPair:   kp,
				Policy:    opts.Policy,
			})
			if err != nil {
				replEngine.StopCDCPoller()
				if ownsDB {
					_ = db.Close()
				}
				return nil, fmt.Errorf("failed to initialize swarm manager: %w", err)
			}
			if opts.Logger != nil {
				swarmMgr.SetLogger(opts.Logger)
			}

			swarmMgr.OnRawConnection(func(conn net.Conn, peer *hyperswarm.PeerConnection) {
				if transportMode == config.TransportHybrid && peer != nil && engine.hasActiveTunnelPeer(peer.RemotePublicKey) {
					_ = conn.Close()
					return
				}
				go replicator.HandleConnection(conn)
			})

			if err := swarmMgr.Join(opts.SwarmTopic); err != nil {
				replEngine.StopCDCPoller()
				_ = swarmMgr.Close()
				if ownsDB {
					_ = db.Close()
				}
				return nil, fmt.Errorf("failed to join swarm topic: %w", err)
			}

			// Intra-LAN discovery is ALWAYS enabled: start background LAN discovery beacon broadcaster
			routableDHT := internalp2p.NormalizeDHTAddr(swarmMgr.DHTAddr())
			beaconCtx, beaconCancel := context.WithCancel(context.Background())
			engine.beaconCancel = beaconCancel
			beaconMsg := internalp2p.BeaconMessage{
				Cluster: "sqlite-p2p",
				Topic:   topicHex,
				DHTAddr: routableDHT,
				NodeID:  opts.NodeID,
			}
			_ = internalp2p.StartBeaconBroadcaster(beaconCtx, beaconMsg, beaconPort, 2500*time.Millisecond)

			// Initialize Cross-LAN Nostr Discovery Client when CrossLANMode is "nostr" or "both"
			if crossMode == config.CrossLANNostr || crossMode == config.CrossLANBoth {
				announceInterval := time.Duration(opts.NostrRelay.EffectiveAnnounceIntervalSec()) * time.Second
				if opts.NostrAnnounceInterval > 0 {
					announceInterval = opts.NostrAnnounceInterval
				}
				timeout := time.Duration(opts.NostrRelay.EffectiveTimeoutSec()) * time.Second
				advAddr := resolveAdvertiseEndpoint(opts.NostrRelay.AdvertiseAddr, routableDHT, swarmMgr.Port())

				nostrClient, err := internalp2p.NewNostrDiscoveryClient(internalp2p.NostrDiscoveryOptions{
					RelayURL:         opts.NostrRelay.URL,
					Relays:           opts.NostrRelay.Relays,
					APIKey:           opts.NostrRelay.APIKey,
					NodeID:           opts.NodeID,
					KeyPair:          swarmMgr.KeyPair(),
					Topic:            opts.SwarmTopic,
					Endpoints:        []string{advAddr},
					AnnounceInterval: announceInterval,
					Timeout:          timeout,
					TLSSkipVerify:    opts.NostrRelay.TLSSkipVerify,
					Policy:           engine.Policy,
					DialPeer:         swarmMgr.ConnectDirect,
					Logger:           opts.Logger,
				})
				if err != nil {
					beaconCancel()
					replEngine.StopCDCPoller()
					_ = swarmMgr.Close()
					if ownsDB {
						_ = db.Close()
					}
					return nil, fmt.Errorf("failed to initialize nostr discovery client: %w", err)
				}
				nostrClient.Start()
				engine.crossLANDisc = nostrClient
				engine.nostrDiscovery = nostrClient
			}
			engine.swarm = swarmMgr
		}

		engine.feed = feed
		engine.replicator = replicator
		engine.replEngine = replEngine

		if transportMode == config.TransportWSTunnel || transportMode == config.TransportHybrid {
			if opts.InProcessHub != nil {
				closer, err := opts.InProcessHub.AttachLocalPeer(opts.SwarmTopic, kp.Public, engine.handleTunnelPeerConn)
				if err != nil {
					_ = engine.Close()
					return nil, fmt.Errorf("failed to attach in-process tunnel hub: %w", err)
				}
				engine.inprocCloser = closer
			} else if opts.WSTunnel != nil && strings.TrimSpace(opts.WSTunnel.TunnelURL) != "" {
				wsClient, err := internalp2p.NewWSTunnelClient(internalp2p.WSTunnelClientOptions{
					TunnelURL:        opts.WSTunnel.TunnelURL,
					FallbackURLs:     opts.WSTunnel.FallbackURLs,
					AuthToken:        opts.WSTunnel.AuthToken,
					UseNIP42Auth:     opts.WSTunnel.UseNIP42Auth,
					NodeID:           opts.NodeID,
					Topic:            opts.SwarmTopic,
					KeyPair:          kp,
					PingInterval:     time.Duration(opts.WSTunnel.EffectivePingIntervalSec()) * time.Second,
					ReconnectInitial: time.Duration(opts.WSTunnel.EffectiveReconnectInitialMs()) * time.Millisecond,
					ReconnectMax:     time.Duration(opts.WSTunnel.EffectiveReconnectMaxMs()) * time.Millisecond,
					MaxFrameBytes:    opts.WSTunnel.EffectiveMaxFrameBytes(),
					OnPeerConn:       engine.handleTunnelPeerConn,
					Logger:           opts.Logger,
				})
				if err != nil {
					_ = engine.Close()
					return nil, fmt.Errorf("failed to initialize ws tunnel client: %w", err)
				}
				wsClient.Start()
				engine.wsClient = wsClient
			}
		}
	}

	return engine, nil
}

// OpenEngineFromConfig loads a NodeConfig from a JSON file and initializes an Engine instance.
func OpenEngineFromConfig(path string) (*Engine, error) {
	cfg, err := config.LoadConfigFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to load engine config: %w", err)
	}
	return OpenEngineFromNodeConfig(cfg)
}

// OpenEngineFromNodeConfig initializes an Engine instance using a NodeConfig struct.
func OpenEngineFromNodeConfig(cfg *config.NodeConfig) (*Engine, error) {
	if cfg == nil {
		return nil, errors.New("node config cannot be nil")
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid node config: %w", err)
	}

	pol, err := cfg.BuildPolicy()
	if err != nil {
		return nil, fmt.Errorf("failed to build replication policy: %w", err)
	}

	var topic [32]byte
	if cfg.SwarmTopic != "" {
		copy(topic[:], []byte(cfg.SwarmTopic))
	}

	var bootstrap []string
	bootstrap = append(bootstrap, cfg.Bootstrap...)
	bootstrap = append(bootstrap, cfg.PeerAddrs...)

	opts := EngineOptions{
		NodeID:        cfg.NodeID,
		DBPath:        cfg.DBPath,
		DefaultTable:  cfg.DefaultTable,
		IncludeTables: cfg.IncludeTables,
		ExcludeTables: cfg.ExcludeTables,
		EnableWAL:     cfg.EnableWAL,
		EnableCrypto:  cfg.EnableCrypto,
		SwarmTopic:    topic,
		SwarmPort:     cfg.SwarmPort,
		CrossLANMode:  cfg.EffectiveCrossLANMode(),
		TransportMode: cfg.EffectiveTransportMode(),
		Bootstrap:     bootstrap,
		NostrRelay:    cfg.NostrRelay,
		WSTunnel:      cfg.WSTunnel,
		Policy:        pol,
	}

	engine, err := OpenEngine(opts)
	if err != nil {
		return nil, err
	}

	for _, peerAddr := range cfg.PeerAddrs {
		peerAddr = strings.TrimSpace(peerAddr)
		if peerAddr == "" {
			continue
		}
		host, portStr, err := net.SplitHostPort(peerAddr)
		if err == nil {
			if port, err := strconv.Atoi(portStr); err == nil && port > 0 {
				go func(h string, p int) {
					time.Sleep(500 * time.Millisecond)
					if engine.Swarm() != nil {
						_ = engine.Swarm().ConnectDirect(h, p)
					}
				}(host, port)
			}
		}
	}

	return engine, nil
}

// DB returns the underlying sql.DB instance.
func (e *Engine) DB() *sql.DB {
	return e.db
}

// Repository returns the underlying store.Repository instance.
func (e *Engine) Repository() *store.Repository {
	return e.repo
}

// ChangesetTracker returns the underlying store.ChangesetTracker instance.
func (e *Engine) ChangesetTracker() *store.ChangesetTracker {
	return e.tracker
}

// KeyRegistry returns the configured crypto.KeyRegistry instance, if any.
func (e *Engine) KeyRegistry() *crypto.KeyRegistry {
	return e.keys
}

// ReplicationEngine returns the internal p2p.ReplicationEngine instance, if initialized.
func (e *Engine) ReplicationEngine() *internalp2p.ReplicationEngine {
	return e.replEngine
}

// Replicator returns the internal p2p.Replicator instance, if initialized.
func (e *Engine) Replicator() *internalp2p.Replicator {
	return e.replicator
}

// ChangesetFeed returns the internal p2p.ChangesetFeed instance, if initialized.
func (e *Engine) ChangesetFeed() *internalp2p.ChangesetFeed {
	return e.feed
}

// Swarm returns the internal p2p.SwarmManager instance, if initialized.
func (e *Engine) Swarm() *internalp2p.SwarmManager {
	return e.swarm
}

// CrossLANDiscovery returns the active CrossLANDiscoveryClient interface instance, if initialized.
func (e *Engine) CrossLANDiscovery() internalp2p.CrossLANDiscoveryClient {
	return e.crossLANDisc
}

// NostrDiscovery returns the active NostrDiscoveryClient instance, if initialized.
func (e *Engine) NostrDiscovery() *internalp2p.NostrDiscoveryClient {
	return e.nostrDiscovery
}

// CrossLANMode returns the effective cross-LAN discovery mode configured for the Engine.
func (e *Engine) CrossLANMode() config.CrossLANMode {
	return e.crossLANMode
}

// TransportMode returns the effective replication transport mode configured for the Engine.
func (e *Engine) TransportMode() config.TransportMode {
	return e.transportMode
}

// Policy returns the active replication gating policy.
func (e *Engine) Policy() *policy.ReplicationPolicy {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.swarm != nil {
		return e.swarm.Policy()
	}
	return e.policy
}

// SetPolicy dynamically sets the replication gating policy and evicts disallowed peers.
func (e *Engine) SetPolicy(p *policy.ReplicationPolicy) {
	if p == nil {
		p = policy.New(policy.ModeAllAllowed)
	}
	e.mu.Lock()
	e.policy = p
	swarm := e.swarm
	e.mu.Unlock()
	if swarm != nil {
		swarm.SetPolicy(p)
	}
	_ = e.evictDisallowedTunnelPeers(p)
}

// DisconnectPeer terminates any active connection to the specified peer public key.
func (e *Engine) DisconnectPeer(remotePK [32]byte) error {
	e.mu.RLock()
	swarm := e.swarm
	e.mu.RUnlock()

	var err error
	if swarm != nil {
		err = swarm.DisconnectPeer(remotePK)
	}
	e.tunnelMu.Lock()
	tc := e.tunnelPeers[remotePK]
	delete(e.tunnelPeers, remotePK)
	e.tunnelMu.Unlock()
	if tc != nil {
		_ = tc.Close()
	}
	return err
}

// EvictDisallowed checks all currently connected peers against the active policy and disconnects disallowed peers.
func (e *Engine) EvictDisallowed() int {
	e.mu.RLock()
	swarm := e.swarm
	e.mu.RUnlock()

	count := 0
	if swarm != nil {
		count += swarm.EvictDisallowed()
	}
	count += e.evictDisallowedTunnelPeers(e.Policy())
	return count
}

func (e *Engine) evictDisallowedTunnelPeers(pol *policy.ReplicationPolicy) int {
	if pol == nil {
		return 0
	}
	e.tunnelMu.Lock()
	var toClose []*secretstream.Conn
	for pk, tc := range e.tunnelPeers {
		if !pol.IsAllowed(pk) {
			toClose = append(toClose, tc)
			delete(e.tunnelPeers, pk)
		}
	}
	e.tunnelMu.Unlock()
	for _, tc := range toClose {
		_ = tc.Close()
	}
	return len(toClose)
}

func (e *Engine) hasActiveTunnelPeer(remotePK [32]byte) bool {
	e.tunnelMu.Lock()
	defer e.tunnelMu.Unlock()
	_, ok := e.tunnelPeers[remotePK]
	return ok
}

func (e *Engine) hasActiveSwarmPeer(remotePK [32]byte) bool {
	e.mu.RLock()
	swarm := e.swarm
	e.mu.RUnlock()
	if swarm == nil || swarm.Swarm() == nil {
		return false
	}
	for _, pc := range swarm.Swarm().Connections() {
		if pc != nil && pc.RemotePublicKey == remotePK {
			return true
		}
	}
	return false
}

func (e *Engine) handleTunnelPeerConn(rawConn net.Conn, remotePK [32]byte) {
	if pol := e.Policy(); pol != nil && !pol.IsAllowed(remotePK) {
		_ = rawConn.Close()
		return
	}
	if e.transportMode == config.TransportHybrid && e.hasActiveSwarmPeer(remotePK) {
		_ = rawConn.Close()
		return
	}
	if e.keyPair == nil || e.replicator == nil {
		_ = rawConn.Close()
		return
	}

	isInitiator := bytes.Compare(e.keyPair.Public[:], remotePK[:]) < 0
	secConn, err := secretstream.Upgrade(rawConn, e.keyPair, isInitiator)
	if err != nil {
		_ = rawConn.Close()
		return
	}
	authedPK := secConn.RemotePublicKey()
	if pol := e.Policy(); pol != nil && !pol.IsAllowed(authedPK) {
		_ = secConn.Close()
		return
	}
	if e.transportMode == config.TransportHybrid && e.hasActiveSwarmPeer(authedPK) {
		_ = secConn.Close()
		return
	}

	e.tunnelMu.Lock()
	if existing, ok := e.tunnelPeers[authedPK]; ok && existing != nil {
		_ = existing.Close()
	}
	e.tunnelPeers[authedPK] = secConn
	e.tunnelMu.Unlock()

	defer func() {
		e.tunnelMu.Lock()
		if cur, ok := e.tunnelPeers[authedPK]; ok && cur == secConn {
			delete(e.tunnelPeers, authedPK)
		}
		e.tunnelMu.Unlock()
	}()

	e.replicator.HandleConnection(secConn)
}

// Put writes or upserts a record into the repository and triggers changeset tracking.
func (e *Engine) Put(ctx context.Context, key string, metadata json.RawMessage, data []byte) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.replEngine != nil {
		return e.replEngine.PutLocal(ctx, key, metadata, data)
	}
	return e.tracker.Put(ctx, key, metadata, data)
}

// Get retrieves a record by key, decrypting the payload if a KeyRegistry is configured.
func (e *Engine) Get(ctx context.Context, key string) (*store.Record, error) {
	return e.repo.Get(ctx, key)
}

// GetRaw retrieves a record by key without decrypting the payload.
func (e *Engine) GetRaw(ctx context.Context, key string) (*store.Record, error) {
	return e.repo.GetRaw(ctx, key)
}

// List retrieves records matching a key prefix with pagination.
func (e *Engine) List(ctx context.Context, prefix string, limit, offset int) ([]store.Record, error) {
	return e.repo.List(ctx, prefix, limit, offset)
}

// Delete removes a record by key and emits an OpDelete changeset.
func (e *Engine) Delete(ctx context.Context, key string) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.replEngine != nil {
		return e.replEngine.DeleteLocal(ctx, key)
	}
	return e.tracker.Delete(ctx, key)
}

// DrainCDCOutbox triggers an immediate scan for new tables and drains pending SQLite CDC outbox entries.
func (e *Engine) DrainCDCOutbox(ctx context.Context) (int, error) {
	e.mu.RLock()
	repl := e.replEngine
	e.mu.RUnlock()
	if repl == nil {
		return 0, nil
	}
	return repl.DrainCDCOutbox(ctx)
}

// Close closes the engine and releases underlying database and network resources.
func (e *Engine) Close() error {
	e.mu.Lock()
	beaconCancel := e.beaconCancel
	e.beaconCancel = nil
	crossDisc := e.crossLANDisc
	e.crossLANDisc = nil
	e.nostrDiscovery = nil
	replEngine := e.replEngine
	e.replEngine = nil
	swarm := e.swarm
	e.swarm = nil
	wsClient := e.wsClient
	e.wsClient = nil
	inprocCloser := e.inprocCloser
	e.inprocCloser = nil
	replicator := e.replicator
	e.replicator = nil
	var dbToClose *sql.DB
	if e.ownsDB && e.db != nil {
		dbToClose = e.db
		e.db = nil
	}
	e.mu.Unlock()

	if beaconCancel != nil {
		beaconCancel()
	}

	if crossDisc != nil {
		_ = crossDisc.Close()
	}

	if replEngine != nil {
		replEngine.StopCDCPoller()
	}

	if wsClient != nil {
		_ = wsClient.Close()
	}

	if inprocCloser != nil {
		_ = inprocCloser.Close()
	}

	e.tunnelMu.Lock()
	for pk, tc := range e.tunnelPeers {
		_ = tc.Close()
		delete(e.tunnelPeers, pk)
	}
	e.tunnelMu.Unlock()

	if swarm != nil {
		_ = swarm.Close()
	}

	if replicator != nil {
		_ = replicator.Close()
	}

	if dbToClose != nil {
		return dbToClose.Close()
	}
	return nil
}
