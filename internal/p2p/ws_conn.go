package p2p

import (
	"errors"
	"fmt"
)

const (
	// TunnelFrameVersion is the current binary tunnel framing protocol version.
	TunnelFrameVersion byte = 0x01
	// TunnelHeaderSize is the fixed 66-byte header size: Version(1) + MsgType(1) + SrcPubKey(32) + DstPubKey(32).
	TunnelHeaderSize = 66
	// DefaultMaxTunnelFrameBytes is the default 4 MiB maximum binary frame size.
	DefaultMaxTunnelFrameBytes = 4 * 1024 * 1024
)

// TunnelMsgType identifies the control or data message type of a binary tunnel frame.
type TunnelMsgType byte

const (
	// FramePeerAnnounce announces a peer's presence in a topic room (DstPubKey is zero).
	FramePeerAnnounce TunnelMsgType = 0x01
	// FrameStreamData carries point-to-point encrypted SecretStream payload bytes.
	FrameStreamData TunnelMsgType = 0x02
	// FramePeerLeave notifies peers of a graceful shutdown.
	FramePeerLeave TunnelMsgType = 0x03
	// FrameNIP42Challenge carries a relay-issued NIP-42 authentication challenge.
	FrameNIP42Challenge TunnelMsgType = 0x04
	// FrameNIP42Response carries a client-signed NIP-42 kind:22242 authentication event.
	FrameNIP42Response TunnelMsgType = 0x05
)

var (
	// ErrInvalidTunnelFrame is returned when a binary tunnel frame fails structural or version validation.
	ErrInvalidTunnelFrame = errors.New("invalid tunnel frame")
	// ErrTunnelFrameTooLarge is returned when a binary tunnel frame exceeds MaxFrameBytes.
	ErrTunnelFrameTooLarge = errors.New("tunnel frame exceeds max frame size")
)

// TunnelFrame represents a decoded 66-byte header + payload WebSocket binary tunnel message.
type TunnelFrame struct {
	Version   byte
	MsgType   TunnelMsgType
	SrcPubKey [32]byte
	DstPubKey [32]byte
	Payload   []byte
}

func isValidTunnelMsgType(mt TunnelMsgType) bool {
	return mt >= FramePeerAnnounce && mt <= FrameNIP42Response
}

func effectiveMaxFrameBytes(maxFrameBytes int) int {
	if maxFrameBytes <= 0 {
		return DefaultMaxTunnelFrameBytes
	}
	return maxFrameBytes
}

// EncodeTunnelFrame serializes a TunnelFrame into a binary WebSocket message with strict bounds checks.
func EncodeTunnelFrame(f TunnelFrame, maxFrameBytes int) ([]byte, error) {
	ver := f.Version
	if ver == 0 {
		ver = TunnelFrameVersion
	}
	if ver != TunnelFrameVersion {
		return nil, fmt.Errorf("%w: unsupported version 0x%02x", ErrInvalidTunnelFrame, ver)
	}
	if !isValidTunnelMsgType(f.MsgType) {
		return nil, fmt.Errorf("%w: unknown msg type 0x%02x", ErrInvalidTunnelFrame, byte(f.MsgType))
	}

	limit := effectiveMaxFrameBytes(maxFrameBytes)
	totalLen := TunnelHeaderSize + len(f.Payload)
	if totalLen > limit {
		return nil, fmt.Errorf("%w: %d > %d", ErrTunnelFrameTooLarge, totalLen, limit)
	}

	buf := make([]byte, totalLen)
	buf[0] = ver
	buf[1] = byte(f.MsgType)
	copy(buf[2:34], f.SrcPubKey[:])
	copy(buf[34:66], f.DstPubKey[:])
	if len(f.Payload) > 0 {
		copy(buf[66:], f.Payload)
	}
	return buf, nil
}

// DecodeTunnelFrame parses and validates a binary WebSocket message into a TunnelFrame.
func DecodeTunnelFrame(raw []byte, maxFrameBytes int) (TunnelFrame, error) {
	limit := effectiveMaxFrameBytes(maxFrameBytes)
	if len(raw) > limit {
		return TunnelFrame{}, fmt.Errorf("%w: %d > %d", ErrTunnelFrameTooLarge, len(raw), limit)
	}
	if len(raw) < TunnelHeaderSize {
		return TunnelFrame{}, fmt.Errorf("%w: length %d < %d", ErrInvalidTunnelFrame, len(raw), TunnelHeaderSize)
	}
	if raw[0] != TunnelFrameVersion {
		return TunnelFrame{}, fmt.Errorf("%w: unsupported version 0x%02x", ErrInvalidTunnelFrame, raw[0])
	}
	mt := TunnelMsgType(raw[1])
	if !isValidTunnelMsgType(mt) {
		return TunnelFrame{}, fmt.Errorf("%w: unknown msg type 0x%02x", ErrInvalidTunnelFrame, raw[1])
	}

	var f TunnelFrame
	f.Version = raw[0]
	f.MsgType = mt
	copy(f.SrcPubKey[:], raw[2:34])
	copy(f.DstPubKey[:], raw[34:66])
	if len(raw) > TunnelHeaderSize {
		f.Payload = make([]byte, len(raw)-TunnelHeaderSize)
		copy(f.Payload, raw[TunnelHeaderSize:])
	}
	return f, nil
}
