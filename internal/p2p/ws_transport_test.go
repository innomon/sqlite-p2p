package p2p

import (
	"bytes"
	"testing"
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
