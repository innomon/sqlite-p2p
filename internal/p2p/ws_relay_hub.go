package p2p

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// WSTunnelHubOptions configures an embeddable WSTunnelHub server broker.
type WSTunnelHubOptions struct {
	AuthToken     string
	RequireNIP42  bool
	MaxFrameBytes int
	Logger        *slog.Logger
}

type hubSession struct {
	topic  [32]byte
	pubKey [32]byte
	wsConn *websocket.Conn
	writeM sync.Mutex
	inproc *localPeerSession
	closed chan struct{}
	once   sync.Once
}

func (s *hubSession) sendRaw(raw []byte) error {
	if s.inproc != nil {
		s.inproc.deliverRaw(raw)
		return nil
	}
	s.writeM.Lock()
	defer s.writeM.Unlock()
	if s.wsConn == nil {
		return net.ErrClosed
	}
	return s.wsConn.WriteMessage(websocket.BinaryMessage, raw)
}

func (s *hubSession) close() {
	s.once.Do(func() {
		close(s.closed)
		if s.wsConn != nil {
			_ = s.wsConn.Close()
		}
		if s.inproc != nil {
			s.inproc.closeAll()
		}
	})
}

// WSTunnelHub is an embeddable WebSocket binary frame broker for /p2p-tunnel/{swarm_topic_hex}.
type WSTunnelHub struct {
	mu            sync.RWMutex
	topics        map[[32]byte]map[[32]byte]*hubSession
	authToken     string
	requireNIP42  bool
	maxFrameBytes int
	upgrader      websocket.Upgrader
	logger        *slog.Logger
}

// NewWSTunnelHub creates a new WSTunnelHub instance.
func NewWSTunnelHub(opts WSTunnelHubOptions) *WSTunnelHub {
	return &WSTunnelHub{
		topics:        make(map[[32]byte]map[[32]byte]*hubSession),
		authToken:     opts.AuthToken,
		requireNIP42:  opts.RequireNIP42,
		maxFrameBytes: effectiveMaxFrameBytes(opts.MaxFrameBytes),
		upgrader: websocket.Upgrader{
			CheckOrigin: func(r *http.Request) bool { return true },
		},
		logger: opts.Logger,
	}
}

func parseLowerHex32(s string) ([32]byte, bool) {
	var out [32]byte
	if len(s) != 64 {
		return out, false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return out, false
		}
	}
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != 32 {
		return out, false
	}
	copy(out[:], b)
	return out, true
}

func extractTopicFromPath(path string) string {
	trimmed := strings.TrimSuffix(path, "/")
	idx := strings.LastIndex(trimmed, "/")
	if idx < 0 {
		return trimmed
	}
	return trimmed[idx+1:]
}

// ServeHTTP handles WebSocket tunnel upgrade requests at /p2p-tunnel/{swarm_topic_hex}.
func (h *WSTunnelHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	topicHex := extractTopicFromPath(r.URL.Path)
	topic, ok := parseLowerHex32(topicHex)
	if !ok {
		http.Error(w, "invalid swarm topic: must be 64-char lowercase hex", http.StatusBadRequest)
		return
	}

	if h.authToken != "" {
		const prefix = "Bearer "
		authHdr := r.Header.Get("Authorization")
		if !strings.HasPrefix(authHdr, prefix) ||
			subtle.ConstantTimeCompare([]byte(authHdr[len(prefix):]), []byte(h.authToken)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
	}

	pubKeyHex := strings.ToLower(strings.TrimSpace(r.Header.Get("X-P2P-Peer-PubKey")))
	pubKey, ok := parseLowerHex32(pubKeyHex)
	if !ok {
		http.Error(w, "missing or invalid X-P2P-Peer-PubKey", http.StatusBadRequest)
		return
	}

	wsConn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	wsConn.SetReadLimit(int64(h.maxFrameBytes))

	if h.requireNIP42 {
		if err := h.performNIP42Challenge(wsConn, pubKey); err != nil {
			_ = wsConn.WriteControl(
				websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "nip42 auth failed"),
				time.Now().Add(time.Second),
			)
			_ = wsConn.Close()
			return
		}
	}

	sess := &hubSession{
		topic:  topic,
		pubKey: pubKey,
		wsConn: wsConn,
		closed: make(chan struct{}),
	}
	h.registerSession(sess)
	defer h.removeSession(sess)

	h.readLoop(sess)
}

func (h *WSTunnelHub) performNIP42Challenge(wsConn *websocket.Conn, peerPK [32]byte) error {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	challenge := hex.EncodeToString(nonce[:])
	payload, _ := json.Marshal(map[string]string{"challenge": challenge})
	chRaw, err := EncodeTunnelFrame(TunnelFrame{
		Version:   TunnelFrameVersion,
		MsgType:   FrameNIP42Challenge,
		DstPubKey: peerPK,
		Payload:   payload,
	}, h.maxFrameBytes)
	if err != nil {
		return err
	}
	if err := wsConn.WriteMessage(websocket.BinaryMessage, chRaw); err != nil {
		return err
	}

	_ = wsConn.SetReadDeadline(time.Now().Add(10 * time.Second))
	defer func() { _ = wsConn.SetReadDeadline(time.Time{}) }()

	msgType, raw, err := wsConn.ReadMessage()
	if err != nil {
		return err
	}
	if msgType != websocket.BinaryMessage {
		return errors.New("expected binary nip42 response")
	}
	frame, err := DecodeTunnelFrame(raw, h.maxFrameBytes)
	if err != nil || frame.MsgType != FrameNIP42Response || frame.SrcPubKey != peerPK {
		return errors.New("invalid nip42 response frame")
	}
	var ev NostrEvent
	if err := json.Unmarshal(frame.Payload, &ev); err != nil {
		return err
	}
	if ev.Kind != KindClientAuth {
		return errors.New("unexpected nostr event kind")
	}
	if err := VerifyNostrEvent(&ev, time.Now(), 5*time.Minute); err != nil {
		return err
	}
	for _, tag := range ev.Tags {
		if len(tag) >= 2 && tag[0] == "challenge" && tag[1] == challenge {
			return nil
		}
	}
	return errors.New("nip42 challenge mismatch")
}

func (h *WSTunnelHub) registerSession(sess *hubSession) {
	h.mu.Lock()
	peers, ok := h.topics[sess.topic]
	if !ok {
		peers = make(map[[32]byte]*hubSession)
		h.topics[sess.topic] = peers
	}
	old := peers[sess.pubKey]
	peers[sess.pubKey] = sess
	h.mu.Unlock()

	if old != nil && old != sess {
		old.close()
	}
}

func (h *WSTunnelHub) removeSession(sess *hubSession) {
	h.mu.Lock()
	if peers, ok := h.topics[sess.topic]; ok {
		if cur, exists := peers[sess.pubKey]; exists && cur == sess {
			delete(peers, sess.pubKey)
			if len(peers) == 0 {
				delete(h.topics, sess.topic)
			}
		}
	}
	h.mu.Unlock()
	sess.close()
}

func (h *WSTunnelHub) readLoop(sess *hubSession) {
	for {
		msgType, raw, err := sess.wsConn.ReadMessage()
		if err != nil {
			return
		}
		if msgType != websocket.BinaryMessage {
			continue
		}
		frame, err := DecodeTunnelFrame(raw, h.maxFrameBytes)
		if err != nil {
			continue
		}
		if frame.SrcPubKey != sess.pubKey {
			if h.logger != nil {
				h.logger.Warn("dropped spoofed tunnel frame", "event", "tunnel_spoof_dropped")
			}
			continue
		}
		h.routeFrame(sess, frame, raw)
	}
}

func (h *WSTunnelHub) routeFrame(sender *hubSession, frame TunnelFrame, raw []byte) {
	switch frame.MsgType {
	case FramePeerAnnounce:
		h.mu.RLock()
		peers := h.topics[sender.topic]
		others := make([]*hubSession, 0, len(peers))
		for pk, s := range peers {
			if pk != sender.pubKey {
				others = append(others, s)
			}
		}
		h.mu.RUnlock()

		for _, other := range others {
			_ = other.sendRaw(raw)
			// Also notify the newcomer about existing peers in the topic room.
			backAnn, err := EncodeTunnelFrame(TunnelFrame{
				Version:   TunnelFrameVersion,
				MsgType:   FramePeerAnnounce,
				SrcPubKey: other.pubKey,
			}, h.maxFrameBytes)
			if err == nil {
				_ = sender.sendRaw(backAnn)
			}
		}
	case FrameStreamData:
		h.mu.RLock()
		var dst *hubSession
		if peers, ok := h.topics[sender.topic]; ok {
			dst = peers[frame.DstPubKey]
		}
		h.mu.RUnlock()
		if dst != nil {
			_ = dst.sendRaw(raw)
		}
	case FramePeerLeave:
		h.mu.RLock()
		peers := h.topics[sender.topic]
		others := make([]*hubSession, 0, len(peers))
		for pk, s := range peers {
			if pk != sender.pubKey {
				others = append(others, s)
			}
		}
		h.mu.RUnlock()
		for _, other := range others {
			_ = other.sendRaw(raw)
		}
		h.removeSession(sender)
	}
}

// AttachLocalPeer attaches a co-located node directly to the hub in-memory without network serialization.
func (h *WSTunnelHub) AttachLocalPeer(
	topic [32]byte,
	pubKey [32]byte,
	onPeer func(conn net.Conn, remotePK [32]byte),
) (io.Closer, error) {
	ls := &localPeerSession{
		hub:    h,
		topic:  topic,
		pubKey: pubKey,
		onPeer: onPeer,
		conns:  make(map[[32]byte]*TunnelConn),
	}
	sess := &hubSession{
		topic:  topic,
		pubKey: pubKey,
		inproc: ls,
		closed: make(chan struct{}),
	}
	ls.sess = sess
	h.registerSession(sess)

	// Announce local peer to existing topic peers (which also triggers back-announcements).
	if annRaw, err := EncodeTunnelFrame(TunnelFrame{
		Version:   TunnelFrameVersion,
		MsgType:   FramePeerAnnounce,
		SrcPubKey: pubKey,
	}, h.maxFrameBytes); err == nil {
		h.routeFrame(sess, TunnelFrame{
			Version:   TunnelFrameVersion,
			MsgType:   FramePeerAnnounce,
			SrcPubKey: pubKey,
		}, annRaw)
	}
	return ls, nil
}

type localPeerSession struct {
	hub    *WSTunnelHub
	sess   *hubSession
	topic  [32]byte
	pubKey [32]byte
	onPeer func(conn net.Conn, remotePK [32]byte)

	mu     sync.Mutex
	conns  map[[32]byte]*TunnelConn
	closed bool
}

func (l *localPeerSession) getOrCreateConn(remotePK [32]byte) (*TunnelConn, bool) {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil, false
	}
	if c, ok := l.conns[remotePK]; ok {
		l.mu.Unlock()
		return c, false
	}
	c := NewTunnelConn(
		l.pubKey,
		remotePK,
		l.hub.maxFrameBytes,
		DefaultInboundQueueCap,
		func(ctx context.Context, raw []byte) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
			frame, err := DecodeTunnelFrame(raw, l.hub.maxFrameBytes)
			if err != nil {
				return err
			}
			l.hub.routeFrame(l.sess, frame, raw)
			return nil
		},
		func() {
			l.mu.Lock()
			delete(l.conns, remotePK)
			l.mu.Unlock()
		},
	)
	l.conns[remotePK] = c
	l.mu.Unlock()
	if l.onPeer != nil {
		go l.onPeer(c, remotePK)
	}
	return c, true
}

func (l *localPeerSession) deliverRaw(raw []byte) {
	frame, err := DecodeTunnelFrame(raw, l.hub.maxFrameBytes)
	if err != nil {
		return
	}
	switch frame.MsgType {
	case FramePeerAnnounce:
		l.getOrCreateConn(frame.SrcPubKey)
	case FrameStreamData:
		if c, _ := l.getOrCreateConn(frame.SrcPubKey); c != nil {
			c.Deliver(frame.Payload)
		}
	case FramePeerLeave:
		l.mu.Lock()
		c := l.conns[frame.SrcPubKey]
		delete(l.conns, frame.SrcPubKey)
		l.mu.Unlock()
		if c != nil {
			_ = c.Close()
		}
	}
}

func (l *localPeerSession) closeAll() {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	l.closed = true
	toClose := make([]*TunnelConn, 0, len(l.conns))
	for _, c := range l.conns {
		toClose = append(toClose, c)
	}
	l.conns = make(map[[32]byte]*TunnelConn)
	l.mu.Unlock()

	for _, c := range toClose {
		_ = c.Close()
	}
}

func (l *localPeerSession) Close() error {
	if leaveRaw, err := EncodeTunnelFrame(TunnelFrame{
		Version:   TunnelFrameVersion,
		MsgType:   FramePeerLeave,
		SrcPubKey: l.pubKey,
	}, l.hub.maxFrameBytes); err == nil {
		l.hub.routeFrame(l.sess, TunnelFrame{
			Version:   TunnelFrameVersion,
			MsgType:   FramePeerLeave,
			SrcPubKey: l.pubKey,
		}, leaveRaw)
	} else {
		l.hub.removeSession(l.sess)
	}
	return nil
}
