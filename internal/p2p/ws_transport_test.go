package p2p

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"go-pear/pkg/secretstream"
)

func TestTunnelFrameEncodeDecode(t *testing.T) {
	var src, dst [32]byte
	for i := range src {
		src[i] = byte(i + 1)
		dst[i] = byte(255 - i)
	}

	msgTypes := []TunnelMsgType{
		FramePeerAnnounce,
		FrameStreamData,
		FramePeerLeave,
		FrameNIP42Challenge,
		FrameNIP42Response,
	}

	for _, mt := range msgTypes {
		payload := []byte("hello-tunnel-payload")
		if mt == FramePeerAnnounce || mt == FramePeerLeave {
			payload = nil
		}
		in := TunnelFrame{
			Version:   TunnelFrameVersion,
			MsgType:   mt,
			SrcPubKey: src,
			DstPubKey: dst,
			Payload:   payload,
		}
		raw, err := EncodeTunnelFrame(in, DefaultMaxTunnelFrameBytes)
		if err != nil {
			t.Fatalf("EncodeTunnelFrame(%d) failed: %v", mt, err)
		}
		if len(raw) != TunnelHeaderSize+len(payload) {
			t.Fatalf("expected length %d, got %d", TunnelHeaderSize+len(payload), len(raw))
		}
		out, err := DecodeTunnelFrame(raw, DefaultMaxTunnelFrameBytes)
		if err != nil {
			t.Fatalf("DecodeTunnelFrame(%d) failed: %v", mt, err)
		}
		if out.Version != TunnelFrameVersion || out.MsgType != mt || out.SrcPubKey != src || out.DstPubKey != dst {
			t.Fatalf("decoded header mismatch: got %+v, want %+v", out, in)
		}
		if !bytes.Equal(out.Payload, payload) {
			t.Fatalf("decoded payload mismatch: got %q, want %q", out.Payload, payload)
		}
	}
}

func TestTunnelFrameBoundsAndValidation(t *testing.T) {
	// Short frame (< 66 bytes)
	if _, err := DecodeTunnelFrame(make([]byte, 65), DefaultMaxTunnelFrameBytes); err == nil {
		t.Fatal("expected error for short frame")
	}

	// Bad version
	badVer := make([]byte, TunnelHeaderSize)
	badVer[0] = 0x02
	badVer[1] = byte(FrameStreamData)
	if _, err := DecodeTunnelFrame(badVer, DefaultMaxTunnelFrameBytes); err == nil {
		t.Fatal("expected error for unsupported version")
	}

	// Bad msg type
	badType := make([]byte, TunnelHeaderSize)
	badType[0] = TunnelFrameVersion
	badType[1] = 0x99
	if _, err := DecodeTunnelFrame(badType, DefaultMaxTunnelFrameBytes); err == nil {
		t.Fatal("expected error for unknown message type")
	}

	// MaxFrameBytes overflow on encode & decode
	oversized := TunnelFrame{
		Version: TunnelFrameVersion,
		MsgType: FrameStreamData,
		Payload: make([]byte, 100),
	}
	if _, err := EncodeTunnelFrame(oversized, TunnelHeaderSize+50); err == nil {
		t.Fatal("expected error when encoded frame exceeds MaxFrameBytes")
	}
	rawOversized := make([]byte, TunnelHeaderSize+100)
	rawOversized[0] = TunnelFrameVersion
	rawOversized[1] = byte(FrameStreamData)
	if _, err := DecodeTunnelFrame(rawOversized, TunnelHeaderSize+50); err == nil {
		t.Fatal("expected error when decoded frame exceeds MaxFrameBytes")
	}
}


func TestTunnelConn_ReadWritePartialAndClose(t *testing.T) {
	var localPK, remotePK [32]byte
	localPK[0] = 0xAA
	remotePK[0] = 0xBB

	sentCh := make(chan []byte, 4)
	var closedCalled bool
	conn := NewTunnelConn(localPK, remotePK, DefaultMaxTunnelFrameBytes, 8,
		func(ctx context.Context, frame []byte) error {
			select {
			case sentCh <- frame:
				return nil
			case <-ctx.Done():
				return context.DeadlineExceeded
			}
		},
		func() { closedCalled = true },
	)

	// Verify net.Conn interface and addresses
	var _ net.Conn = conn
	if conn.LocalAddr().Network() != "ws-tunnel" || conn.RemoteAddr().Network() != "ws-tunnel" {
		t.Fatalf("unexpected network: %s / %s", conn.LocalAddr().Network(), conn.RemoteAddr().Network())
	}

	// Write encodes FrameStreamData with Src=localPK, Dst=remotePK
	n, err := conn.Write([]byte("abcdef"))
	if err != nil || n != 6 {
		t.Fatalf("Write failed: n=%d err=%v", n, err)
	}
	raw := <-sentCh
	frame, err := DecodeTunnelFrame(raw, DefaultMaxTunnelFrameBytes)
	if err != nil {
		t.Fatalf("DecodeTunnelFrame failed: %v", err)
	}
	if frame.MsgType != FrameStreamData || frame.SrcPubKey != localPK || frame.DstPubKey != remotePK || string(frame.Payload) != "abcdef" {
		t.Fatalf("unexpected encoded frame: %+v", frame)
	}

	// Partial Read buffering
	if !conn.Deliver([]byte("hello-world")) {
		t.Fatal("Deliver failed")
	}
	buf := make([]byte, 5)
	n, err = conn.Read(buf)
	if err != nil || n != 5 || string(buf) != "hello" {
		t.Fatalf("first partial Read got n=%d buf=%q err=%v", n, buf, err)
	}
	buf2 := make([]byte, 10)
	n, err = conn.Read(buf2)
	if err != nil || n != 6 || string(buf2[:n]) != "-world" {
		t.Fatalf("second partial Read got n=%d buf=%q err=%v", n, buf2[:n], err)
	}

	if err := conn.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if !closedCalled {
		t.Fatal("expected onClose callback to run")
	}
	if _, err := conn.Write([]byte("after-close")); err == nil {
		t.Fatal("expected Write after Close to fail")
	}
}

func TestTunnelConn_DeadlinesAndOverflow(t *testing.T) {
	var localPK, remotePK [32]byte
	// Blocking sendFn that waits for ctx.Done()
	conn := NewTunnelConn(localPK, remotePK, DefaultMaxTunnelFrameBytes, 2,
		func(ctx context.Context, frame []byte) error {
			<-ctx.Done()
			return context.DeadlineExceeded
		},
		nil,
	)
	defer conn.Close()

	// Read deadline
	_ = conn.SetReadDeadline(time.Now().Add(25 * time.Millisecond))
	buf := make([]byte, 8)
	_, err := conn.Read(buf)
	if ne, ok := err.(net.Error); !ok || !ne.Timeout() {
		t.Fatalf("expected timeout net.Error on Read, got %T: %v", err, err)
	}
	_ = conn.SetReadDeadline(time.Time{})

	// Write deadline / backpressure
	_ = conn.SetWriteDeadline(time.Now().Add(25 * time.Millisecond))
	_, err = conn.Write([]byte("blocked"))
	if ne, ok := err.(net.Error); !ok || !ne.Timeout() {
		t.Fatalf("expected timeout net.Error on Write, got %T: %v", err, err)
	}

	// Inbound queue overflow evicts/closes conn
	if !conn.Deliver([]byte("1")) || !conn.Deliver([]byte("2")) {
		t.Fatal("expected first two Deliver calls to succeed")
	}
	if conn.Deliver([]byte("3")) {
		t.Fatal("expected third Deliver to overflow and close conn")
	}
}


func TestWSTunnelHub_ValidationAuthAndAntiSpoofing(t *testing.T) {
	hub := NewWSTunnelHub(WSTunnelHubOptions{
		AuthToken: "secret-bearer",
	})
	srv := httptest.NewServer(hub)
	defer srv.Close()

	// 1. Invalid topic returns HTTP 400
	resp, err := http.Get(srv.URL + "/p2p-tunnel/not-a-valid-topic")
	if err != nil {
		t.Fatalf("http.Get failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid topic, got %d", resp.StatusCode)
	}

	topicHex := strings.Repeat("ab", 32)
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/p2p-tunnel/" + topicHex

	kpA, _ := secretstream.GenerateKeyPair()
	kpB, _ := secretstream.GenerateKeyPair()
	var spoofedPK [32]byte
	spoofedPK[0] = 0xDE

	// 2. Bad Bearer token returns 401
	badHdr := http.Header{
		"Authorization":    []string{"Bearer wrong-token"},
		"X-P2P-Peer-PubKey": []string{hex.EncodeToString(kpA.Public[:])},
	}
	_, httpResp, err := websocket.DefaultDialer.Dial(wsURL, badHdr)
	if err == nil {
		t.Fatal("expected dial with wrong bearer token to fail")
	}
	if httpResp == nil || httpResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 Unauthorized, got %+v", httpResp)
	}

	// 3. Valid Bearer connects and routes FrameStreamData, dropping spoofed SrcPubKey
	hdrA := http.Header{
		"Authorization":    []string{"Bearer secret-bearer"},
		"X-P2P-Peer-PubKey": []string{hex.EncodeToString(kpA.Public[:])},
	}
	hdrB := http.Header{
		"Authorization":    []string{"Bearer secret-bearer"},
		"X-P2P-Peer-PubKey": []string{hex.EncodeToString(kpB.Public[:])},
	}
	connA, _, err := websocket.DefaultDialer.Dial(wsURL, hdrA)
	if err != nil {
		t.Fatalf("dial A failed: %v", err)
	}
	defer connA.Close()

	connB, _, err := websocket.DefaultDialer.Dial(wsURL, hdrB)
	if err != nil {
		t.Fatalf("dial B failed: %v", err)
	}
	defer connB.Close()

	// Send spoofed FrameStreamData from A (Src = spoofedPK != kpA.Public) -> must be dropped
	spoofRaw, _ := EncodeTunnelFrame(TunnelFrame{
		Version:   TunnelFrameVersion,
		MsgType:   FrameStreamData,
		SrcPubKey: spoofedPK,
		DstPubKey: kpB.Public,
		Payload:   []byte("spoofed"),
	}, DefaultMaxTunnelFrameBytes)
	if err := connA.WriteMessage(websocket.BinaryMessage, spoofRaw); err != nil {
		t.Fatalf("write spoofed failed: %v", err)
	}

	// Send valid FrameStreamData from A -> B
	validRaw, _ := EncodeTunnelFrame(TunnelFrame{
		Version:   TunnelFrameVersion,
		MsgType:   FrameStreamData,
		SrcPubKey: kpA.Public,
		DstPubKey: kpB.Public,
		Payload:   []byte("authentic"),
	}, DefaultMaxTunnelFrameBytes)
	if err := connA.WriteMessage(websocket.BinaryMessage, validRaw); err != nil {
		t.Fatalf("write valid failed: %v", err)
	}

	_ = connB.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, gotRaw, err := connB.ReadMessage()
	if err != nil {
		t.Fatalf("connB ReadMessage failed: %v", err)
	}
	gotFrame, err := DecodeTunnelFrame(gotRaw, DefaultMaxTunnelFrameBytes)
	if err != nil {
		t.Fatalf("DecodeTunnelFrame failed: %v", err)
	}
	if string(gotFrame.Payload) != "authentic" || gotFrame.SrcPubKey != kpA.Public {
		t.Fatalf("expected authentic frame from A, got %+v", gotFrame)
	}
}

func TestWSTunnelHub_NIP42Auth(t *testing.T) {
	hub := NewWSTunnelHub(WSTunnelHubOptions{
		RequireNIP42: true,
	})
	srv := httptest.NewServer(hub)
	defer srv.Close()

	topicHex := strings.Repeat("cd", 32)
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/p2p-tunnel/" + topicHex
	kp, _ := secretstream.GenerateKeyPair()

	hdr := http.Header{
		"X-P2P-Peer-PubKey": []string{hex.EncodeToString(kp.Public[:])},
	}
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, hdr)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer conn.Close()

	// Expect FrameNIP42Challenge (0x04)
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, raw, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("expected NIP-42 challenge frame, got: %v", err)
	}
	chFrame, err := DecodeTunnelFrame(raw, DefaultMaxTunnelFrameBytes)
	if err != nil || chFrame.MsgType != FrameNIP42Challenge {
		t.Fatalf("expected FrameNIP42Challenge, got %+v err=%v", chFrame, err)
	}
	var chPayload struct {
		Challenge string `json:"challenge"`
	}
	if err := json.Unmarshal(chFrame.Payload, &chPayload); err != nil || chPayload.Challenge == "" {
		t.Fatalf("invalid challenge payload: %s err=%v", chFrame.Payload, err)
	}

	// Sign and send valid NIP-42 kind:22242 event
	ev, err := BuildAuthEvent(kp, wsURL, chPayload.Challenge, time.Now())
	if err != nil {
		t.Fatalf("BuildAuthEvent failed: %v", err)
	}
	evBytes, _ := json.Marshal(ev)
	respRaw, _ := EncodeTunnelFrame(TunnelFrame{
		Version:   TunnelFrameVersion,
		MsgType:   FrameNIP42Response,
		SrcPubKey: kp.Public,
		Payload:   evBytes,
	}, DefaultMaxTunnelFrameBytes)
	if err := conn.WriteMessage(websocket.BinaryMessage, respRaw); err != nil {
		t.Fatalf("write NIP-42 response failed: %v", err)
	}

	// Send FramePeerAnnounce after auth -> connection stays open
	annRaw, _ := EncodeTunnelFrame(TunnelFrame{
		Version:   TunnelFrameVersion,
		MsgType:   FramePeerAnnounce,
		SrcPubKey: kp.Public,
	}, DefaultMaxTunnelFrameBytes)
	if err := conn.WriteMessage(websocket.BinaryMessage, annRaw); err != nil {
		t.Fatalf("write announce after NIP-42 auth failed: %v", err)
	}
}


func TestWSTunnelHub_AttachLocalPeerAndDuplicateReplacement(t *testing.T) {
	hub := NewWSTunnelHub(WSTunnelHubOptions{})
	srv := httptest.NewServer(hub)
	defer srv.Close()

	var topic [32]byte
	for i := range topic {
		topic[i] = 0x11
	}
	topicHex := hex.EncodeToString(topic[:])
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/p2p-tunnel/" + topicHex

	kpLocal, _ := secretstream.GenerateKeyPair()
	kpRemote, _ := secretstream.GenerateKeyPair()

	peerConnCh := make(chan net.Conn, 2)
	closer, err := hub.AttachLocalPeer(topic, kpLocal.Public, func(conn net.Conn, remotePK [32]byte) {
		if remotePK == kpRemote.Public {
			peerConnCh <- conn
		}
	})
	if err != nil {
		t.Fatalf("AttachLocalPeer failed: %v", err)
	}
	defer closer.Close()

	// Remote peer connects and announces
	hdr := http.Header{
		"X-P2P-Peer-PubKey": []string{hex.EncodeToString(kpRemote.Public[:])},
	}
	ws1, _, err := websocket.DefaultDialer.Dial(wsURL, hdr)
	if err != nil {
		t.Fatalf("ws1 dial failed: %v", err)
	}
	annRaw, _ := EncodeTunnelFrame(TunnelFrame{
		Version:   TunnelFrameVersion,
		MsgType:   FramePeerAnnounce,
		SrcPubKey: kpRemote.Public,
	}, DefaultMaxTunnelFrameBytes)
	if err := ws1.WriteMessage(websocket.BinaryMessage, annRaw); err != nil {
		t.Fatalf("ws1 announce failed: %v", err)
	}

	// Local peer receives TunnelConn for kpRemote
	var localConn net.Conn
	select {
	case localConn = <-peerConnCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for AttachLocalPeer onPeer callback")
	}
	defer localConn.Close()

	// Local -> Remote
	if _, err := localConn.Write([]byte("from-inproc")); err != nil {
		t.Fatalf("localConn.Write failed: %v", err)
	}
	// Remote should receive FramePeerAnnounce (from local) and/or FrameStreamData
	_ = ws1.SetReadDeadline(time.Now().Add(2 * time.Second))
	var gotData bool
	for i := 0; i < 3; i++ {
		_, raw, err := ws1.ReadMessage()
		if err != nil {
			t.Fatalf("ws1 ReadMessage failed: %v", err)
		}
		f, _ := DecodeTunnelFrame(raw, DefaultMaxTunnelFrameBytes)
		if f.MsgType == FrameStreamData && string(f.Payload) == "from-inproc" {
			gotData = true
			break
		}
	}
	if !gotData {
		t.Fatal("remote ws1 did not receive FrameStreamData from local AttachLocalPeer")
	}

	// Duplicate PeerPubKey reconnect evicts ws1 atomically
	ws2, _, err := websocket.DefaultDialer.Dial(wsURL, hdr)
	if err != nil {
		t.Fatalf("ws2 duplicate dial failed: %v", err)
	}
	defer ws2.Close()

	_ = ws1.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, _, err := ws1.ReadMessage(); err == nil {
		t.Fatal("expected stale ws1 to be closed on duplicate PeerPubKey reconnect")
	}
}


func TestWSTunnelClient_ConnectExchangeLeaveAndReconnect(t *testing.T) {
	hub := NewWSTunnelHub(WSTunnelHubOptions{
		AuthToken: "client-secret",
	})
	srv := httptest.NewServer(hub)
	defer srv.Close()

	var topic [32]byte
	for i := range topic {
		topic[i] = 0x22
	}
	kpA, _ := secretstream.GenerateKeyPair()
	kpB, _ := secretstream.GenerateKeyPair()

	peerACh := make(chan net.Conn, 4)
	peerBCh := make(chan net.Conn, 4)

	clientA, err := NewWSTunnelClient(WSTunnelClientOptions{
		TunnelURL:        "ws" + strings.TrimPrefix(srv.URL, "http") + "/p2p-tunnel",
		AuthToken:        "client-secret",
		NodeID:           "node-a",
		Topic:            topic,
		KeyPair:          kpA,
		PingInterval:     100 * time.Millisecond,
		ReconnectInitial: 20 * time.Millisecond,
		ReconnectMax:     100 * time.Millisecond,
		OnPeerConn: func(conn net.Conn, remotePK [32]byte) {
			if remotePK == kpB.Public {
				peerACh <- conn
			}
		},
	})
	if err != nil {
		t.Fatalf("NewWSTunnelClient A failed: %v", err)
	}
	clientA.Start()
	defer clientA.Close()

	// Client B uses primary dead URL + fallback valid URL to test fallback rotation
	clientB, err := NewWSTunnelClient(WSTunnelClientOptions{
		TunnelURL:        "ws://127.0.0.1:1/dead-endpoint",
		FallbackURLs:     []string{"ws" + strings.TrimPrefix(srv.URL, "http") + "/p2p-tunnel"},
		AuthToken:        "client-secret",
		NodeID:           "node-b",
		Topic:            topic,
		KeyPair:          kpB,
		PingInterval:     100 * time.Millisecond,
		ReconnectInitial: 20 * time.Millisecond,
		ReconnectMax:     100 * time.Millisecond,
		OnPeerConn: func(conn net.Conn, remotePK [32]byte) {
			if remotePK == kpA.Public {
				peerBCh <- conn
			}
		},
	})
	if err != nil {
		t.Fatalf("NewWSTunnelClient B failed: %v", err)
	}
	clientB.Start()
	defer clientB.Close()

	var connA, connB net.Conn
	select {
	case connA = <-peerACh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for clientA OnPeerConn")
	}
	select {
	case connB = <-peerBCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for clientB OnPeerConn")
	}

	if _, err := connA.Write([]byte("ping-over-ws-client")); err != nil {
		t.Fatalf("connA.Write failed: %v", err)
	}
	buf := make([]byte, 64)
	_ = connB.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, err := connB.Read(buf)
	if err != nil || string(buf[:n]) != "ping-over-ws-client" {
		t.Fatalf("connB.Read got %q (err=%v)", buf[:n], err)
	}

	// Simulate forced disconnect on hub -> clientA & clientB reconnect automatically
	hub.mu.RLock()
	for _, s := range hub.topics[topic] {
		s.close()
	}
	hub.mu.RUnlock()

	select {
	case connA2 := <-peerACh:
		_ = connA2.Close()
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for clientA reconnect")
	}
}
