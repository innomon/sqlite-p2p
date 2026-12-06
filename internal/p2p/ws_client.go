package p2p

import (
	"context"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"go-pear/pkg/secretstream"
)

// WSTunnelClientOptions configures an outbound WebSocket data tunnel client.
type WSTunnelClientOptions struct {
	TunnelURL        string
	FallbackURLs     []string
	AuthToken        string
	UseNIP42Auth     bool
	NodeID           string
	Topic            [32]byte
	KeyPair          *secretstream.KeyPair
	PingInterval     time.Duration
	ReconnectInitial time.Duration
	ReconnectMax     time.Duration
	MaxFrameBytes    int
	TLSSkipVerify    bool
	OnPeerConn       func(conn net.Conn, remotePK [32]byte)
	Logger           *slog.Logger
}

// WSTunnelClient maintains a persistent outbound WebSocket tunnel connection
// with Ping/Pong keepalives, NIP-42/Bearer auth, fallback URL rotation, and
// jittered exponential backoff reconnection.
type WSTunnelClient struct {
	opts      WSTunnelClientOptions
	urls      []string
	topicHex  string
	pubKeyHex string

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu        sync.Mutex
	activeWS  *websocket.Conn
	peerConns map[[32]byte]*TunnelConn
	closed    bool
}

// NewWSTunnelClient validates options and constructs a WSTunnelClient.
func NewWSTunnelClient(opts WSTunnelClientOptions) (*WSTunnelClient, error) {
	if opts.KeyPair == nil {
		return nil, errors.New("ws_client: KeyPair is required")
	}
	if opts.Topic == [32]byte{} {
		return nil, errors.New("ws_client: Topic is required")
	}
	topicHex := hex.EncodeToString(opts.Topic[:])
	urls := buildTunnelURLs(opts.TunnelURL, opts.FallbackURLs, topicHex)
	if len(urls) == 0 {
		return nil, errors.New("ws_client: at least one TunnelURL is required")
	}
	if opts.PingInterval <= 0 {
		opts.PingInterval = 25 * time.Second
	}
	if opts.ReconnectInitial <= 0 {
		opts.ReconnectInitial = 500 * time.Millisecond
	}
	if opts.ReconnectMax <= 0 {
		opts.ReconnectMax = 30 * time.Second
	}
	opts.MaxFrameBytes = effectiveMaxFrameBytes(opts.MaxFrameBytes)

	ctx, cancel := context.WithCancel(context.Background())
	return &WSTunnelClient{
		opts:      opts,
		urls:      urls,
		topicHex:  topicHex,
		pubKeyHex: hex.EncodeToString(opts.KeyPair.Public[:]),
		ctx:       ctx,
		cancel:    cancel,
		peerConns: make(map[[32]byte]*TunnelConn),
	}, nil
}

func buildTunnelURLs(primary string, fallbacks []string, topicHex string) []string {
	var out []string
	seen := make(map[string]bool)
	add := func(raw string) {
		u := strings.TrimSpace(raw)
		if u == "" {
			return
		}
		u = strings.TrimRight(u, "/")
		if !strings.HasSuffix(u, "/"+topicHex) {
			u = u + "/" + topicHex
		}
		if !seen[u] {
			seen[u] = true
			out = append(out, u)
		}
	}
	add(primary)
	for _, f := range fallbacks {
		add(f)
	}
	return out
}

// Start launches the background connection and reconnect loop.
func (c *WSTunnelClient) Start() {
	c.wg.Add(1)
	go c.runLoop()
}

// Close gracefully notifies peers with FramePeerLeave and stops the client.
func (c *WSTunnelClient) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	ws := c.activeWS
	c.mu.Unlock()

	if ws != nil {
		if leaveRaw, err := EncodeTunnelFrame(TunnelFrame{
			Version:   TunnelFrameVersion,
			MsgType:   FramePeerLeave,
			SrcPubKey: c.opts.KeyPair.Public,
		}, c.opts.MaxFrameBytes); err == nil {
			_ = ws.WriteControl(websocket.BinaryMessage, leaveRaw, time.Now().Add(500*time.Millisecond))
		}
		_ = ws.Close()
	}

	c.cancel()
	c.closeAllPeerConns()
	c.wg.Wait()
	return nil
}

func (c *WSTunnelClient) closeAllPeerConns() {
	c.mu.Lock()
	conns := make([]*TunnelConn, 0, len(c.peerConns))
	for _, tc := range c.peerConns {
		conns = append(conns, tc)
	}
	c.peerConns = make(map[[32]byte]*TunnelConn)
	c.mu.Unlock()

	for _, tc := range conns {
		_ = tc.Close()
	}
}

func (c *WSTunnelClient) runLoop() {
	defer c.wg.Done()
	backoff := c.opts.ReconnectInitial
	urlIdx := 0
	retries := 0

	for {
		select {
		case <-c.ctx.Done():
			return
		default:
		}

		endpoint := c.urls[urlIdx%len(c.urls)]
		urlIdx++

		connected, err := c.connectAndServe(endpoint)
		if c.ctx.Err() != nil {
			return
		}
		if connected {
			backoff = c.opts.ReconnectInitial
			retries = 0
		} else {
			retries++
		}

		if err != nil && c.opts.Logger != nil {
			if retries > 0 {
				c.opts.Logger.Info("ws tunnel disconnected, reconnecting", "event", "ws_tunnel_reconnect", "url", endpoint, "error", err)
			} else {
				c.opts.Logger.Info("ws tunnel session ended, reconnecting", "event", "ws_tunnel_closed", "url", endpoint, "error", err)
			}
		}

		// Jittered exponential backoff: [0.75*backoff, 1.25*backoff]
		jitter := time.Duration(float64(backoff) * (0.75 + 0.5*rand.Float64()))
		select {
		case <-c.ctx.Done():
			return
		case <-time.After(jitter):
		}

		backoff *= 2
		if backoff > c.opts.ReconnectMax {
			backoff = c.opts.ReconnectMax
		}
	}
}

func (c *WSTunnelClient) connectAndServe(endpoint string) (bool, error) {
	dialer := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
	}
	if c.opts.TLSSkipVerify {
		dialer.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	}
	hdr := http.Header{
		"X-P2P-Peer-PubKey": []string{c.pubKeyHex},
	}
	if c.opts.NodeID != "" {
		hdr.Set("X-P2P-Node-ID", c.opts.NodeID)
	}
	if c.opts.AuthToken != "" {
		hdr.Set("Authorization", "Bearer "+c.opts.AuthToken)
	}

	wsConn, _, err := dialer.DialContext(c.ctx, endpoint, hdr)
	if err != nil {
		return false, err
	}
	wsConn.SetReadLimit(int64(c.opts.MaxFrameBytes))

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		_ = wsConn.Close()
		return false, net.ErrClosed
	}
	c.activeWS = wsConn
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		if c.activeWS == wsConn {
			c.activeWS = nil
		}
		c.mu.Unlock()
		_ = wsConn.Close()
		c.closeAllPeerConns()
	}()

	pongWait := 2*c.opts.PingInterval + 5*time.Second
	if c.opts.PingInterval < time.Second {
		pongWait = 2*c.opts.PingInterval + 200*time.Millisecond
	}
	_ = wsConn.SetReadDeadline(time.Now().Add(pongWait))
	wsConn.SetPongHandler(func(string) error {
		return wsConn.SetReadDeadline(time.Now().Add(pongWait))
	})

	sendCh := make(chan []byte, DefaultInboundQueueCap)
	sessDone := make(chan struct{})
	defer close(sessDone)

	// Writer goroutine handles serialized binary frames and Ping keepalives.
	writeErrCh := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(c.opts.PingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-sessDone:
				return
			case <-c.ctx.Done():
				return
			case raw := <-sendCh:
				if err := wsConn.WriteMessage(websocket.BinaryMessage, raw); err != nil {
					select {
					case writeErrCh <- err:
					default:
					}
					return
				}
			case <-ticker.C:
				if err := wsConn.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second)); err != nil {
					select {
					case writeErrCh <- err:
					default:
					}
					return
				}
			}
		}
	}()

	sendFrame := func(ctx context.Context, raw []byte) error {
		select {
		case sendCh <- raw:
			return nil
		case <-sessDone:
			return net.ErrClosed
		case <-c.ctx.Done():
			return c.ctx.Err()
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	// If NIP-42 is not required, announce immediately; if NIP-42 is used,
	// still announce immediately unless server challenges first (sending announce
	// after NIP-42 response is handled in the read loop too).
	if !c.opts.UseNIP42Auth {
		annRaw, err := EncodeTunnelFrame(TunnelFrame{
			Version:   TunnelFrameVersion,
			MsgType:   FramePeerAnnounce,
			SrcPubKey: c.opts.KeyPair.Public,
		}, c.opts.MaxFrameBytes)
		if err != nil {
			return true, err
		}
		if err := sendFrame(c.ctx, annRaw); err != nil {
			return true, err
		}
	}

	for {
		select {
		case err := <-writeErrCh:
			return true, err
		default:
		}

		msgType, raw, err := wsConn.ReadMessage()
		if err != nil {
			return true, err
		}
		_ = wsConn.SetReadDeadline(time.Now().Add(pongWait))
		if msgType != websocket.BinaryMessage {
			continue
		}
		frame, err := DecodeTunnelFrame(raw, c.opts.MaxFrameBytes)
		if err != nil {
			continue
		}

		switch frame.MsgType {
		case FrameNIP42Challenge:
			if !c.opts.UseNIP42Auth {
				continue
			}
			var ch struct {
				Challenge string `json:"challenge"`
			}
			if json.Unmarshal(frame.Payload, &ch) != nil || ch.Challenge == "" {
				return true, errors.New("ws_client: invalid NIP-42 challenge payload")
			}
			ev, err := BuildAuthEvent(c.opts.KeyPair, endpoint, ch.Challenge, time.Now())
			if err != nil {
				return true, err
			}
			evBytes, _ := json.Marshal(ev)
			respRaw, err := EncodeTunnelFrame(TunnelFrame{
				Version:   TunnelFrameVersion,
				MsgType:   FrameNIP42Response,
				SrcPubKey: c.opts.KeyPair.Public,
				Payload:   evBytes,
			}, c.opts.MaxFrameBytes)
			if err != nil {
				return true, err
			}
			if err := sendFrame(c.ctx, respRaw); err != nil {
				return true, err
			}
			annRaw, err := EncodeTunnelFrame(TunnelFrame{
				Version:   TunnelFrameVersion,
				MsgType:   FramePeerAnnounce,
				SrcPubKey: c.opts.KeyPair.Public,
			}, c.opts.MaxFrameBytes)
			if err == nil {
				_ = sendFrame(c.ctx, annRaw)
			}
		case FramePeerAnnounce:
			if frame.SrcPubKey != c.opts.KeyPair.Public {
				c.getOrCreatePeerConn(frame.SrcPubKey, sendFrame)
			}
		case FrameStreamData:
			if frame.SrcPubKey != c.opts.KeyPair.Public {
				tc := c.getOrCreatePeerConn(frame.SrcPubKey, sendFrame)
				if tc != nil {
					tc.Deliver(frame.Payload)
				}
			}
		case FramePeerLeave:
			c.mu.Lock()
			tc := c.peerConns[frame.SrcPubKey]
			delete(c.peerConns, frame.SrcPubKey)
			c.mu.Unlock()
			if tc != nil {
				_ = tc.Close()
			}
		}
	}
}

func (c *WSTunnelClient) getOrCreatePeerConn(remotePK [32]byte, sendFn func(context.Context, []byte) error) *TunnelConn {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	if tc, ok := c.peerConns[remotePK]; ok {
		c.mu.Unlock()
		return tc
	}
	tc := NewTunnelConn(
		c.opts.KeyPair.Public,
		remotePK,
		c.opts.MaxFrameBytes,
		DefaultInboundQueueCap,
		sendFn,
		func() {
			c.mu.Lock()
			delete(c.peerConns, remotePK)
			c.mu.Unlock()
		},
	)
	c.peerConns[remotePK] = tc
	c.mu.Unlock()
	if c.opts.OnPeerConn != nil {
		go c.opts.OnPeerConn(tc, remotePK)
	}
	return tc
}
