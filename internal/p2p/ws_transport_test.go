package p2p

import (
	"bytes"
	"context"
	"net"
	"testing"
	"time"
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
