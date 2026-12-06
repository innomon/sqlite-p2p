package p2p

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"time"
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

// DefaultInboundQueueCap is the default bounded inbound frame queue capacity per TunnelConn.
const DefaultInboundQueueCap = 256

type tunnelAddr [32]byte

func (a tunnelAddr) Network() string { return "ws-tunnel" }
func (a tunnelAddr) String() string  { return hex.EncodeToString(a[:]) }

type connDeadline struct {
	mu     sync.Mutex
	timer  *time.Timer
	ch     chan struct{}
	closed bool
}

func newConnDeadline() *connDeadline {
	return &connDeadline{ch: make(chan struct{})}
}

func (d *connDeadline) set(t time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.timer != nil {
		d.timer.Stop()
		d.timer = nil
	}
	if d.closed {
		d.ch = make(chan struct{})
		d.closed = false
	}
	if t.IsZero() {
		return
	}
	dur := time.Until(t)
	if dur <= 0 {
		d.closed = true
		close(d.ch)
		return
	}
	ch := d.ch
	d.timer = time.AfterFunc(dur, func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		if !d.closed && d.ch == ch {
			d.closed = true
			close(d.ch)
		}
	})
}

func (d *connDeadline) wait() <-chan struct{} {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.ch
}

// TunnelConn adapts multiplexed binary WebSocket frames for a specific
// (localPK, remotePK) peer pair to Go's standard net.Conn interface.
type TunnelConn struct {
	localPK       [32]byte
	remotePK      [32]byte
	maxFrameBytes int
	sendFn        func(context.Context, []byte) error
	onClose       func()

	inbound chan []byte
	readMu  sync.Mutex
	readBuf []byte

	readDeadline  *connDeadline
	writeDeadline *connDeadline

	closeOnce sync.Once
	closedCh  chan struct{}
}

// NewTunnelConn creates a virtual net.Conn over a WebSocket tunnel transport.
func NewTunnelConn(
	localPK, remotePK [32]byte,
	maxFrameBytes int,
	inboundCap int,
	sendFn func(context.Context, []byte) error,
	onClose func(),
) *TunnelConn {
	if inboundCap <= 0 {
		inboundCap = DefaultInboundQueueCap
	}
	return &TunnelConn{
		localPK:       localPK,
		remotePK:      remotePK,
		maxFrameBytes: effectiveMaxFrameBytes(maxFrameBytes),
		sendFn:        sendFn,
		onClose:       onClose,
		inbound:       make(chan []byte, inboundCap),
		readDeadline:  newConnDeadline(),
		writeDeadline: newConnDeadline(),
		closedCh:      make(chan struct{}),
	}
}

// Deliver enqueues an incoming decrypted-header payload for Read.
// If the bounded inbound queue is full, it evicts/closes the connection and returns false.
func (c *TunnelConn) Deliver(payload []byte) bool {
	cp := make([]byte, len(payload))
	copy(cp, payload)
	select {
	case <-c.closedCh:
		return false
	case c.inbound <- cp:
		return true
	default:
		_ = c.Close()
		return false
	}
}

// Read reads bytes from incoming tunnel frames, buffering partial reads cleanly.
func (c *TunnelConn) Read(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	c.readMu.Lock()
	defer c.readMu.Unlock()

	for len(c.readBuf) == 0 {
		dlCh := c.readDeadline.wait()
		select {
		case <-c.closedCh:
			return 0, io.EOF
		case <-dlCh:
			return 0, os.ErrDeadlineExceeded
		case chunk, ok := <-c.inbound:
			if !ok {
				return 0, io.EOF
			}
			c.readBuf = chunk
		}
	}

	n := copy(b, c.readBuf)
	if n < len(c.readBuf) {
		c.readBuf = c.readBuf[n:]
	} else {
		c.readBuf = nil
	}
	return n, nil
}

// Write encodes b into one or more FrameStreamData frames and sends them via sendFn.
func (c *TunnelConn) Write(b []byte) (int, error) {
	select {
	case <-c.closedCh:
		return 0, net.ErrClosed
	default:
	}
	if c.sendFn == nil {
		return 0, net.ErrClosed
	}

	maxPayload := c.maxFrameBytes - TunnelHeaderSize
	if maxPayload <= 0 {
		return 0, ErrTunnelFrameTooLarge
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dlCh := c.writeDeadline.wait()
	var timedOut bool
	var mu sync.Mutex
	doneWatch := make(chan struct{})
	defer close(doneWatch)
	go func() {
		select {
		case <-c.closedCh:
			cancel()
		case <-dlCh:
			mu.Lock()
			timedOut = true
			mu.Unlock()
			cancel()
		case <-doneWatch:
		}
	}()

	written := 0
	for len(b) > 0 || written == 0 {
		chunkLen := len(b)
		if chunkLen > maxPayload {
			chunkLen = maxPayload
		}
		raw, err := EncodeTunnelFrame(TunnelFrame{
			Version:   TunnelFrameVersion,
			MsgType:   FrameStreamData,
			SrcPubKey: c.localPK,
			DstPubKey: c.remotePK,
			Payload:   b[:chunkLen],
		}, c.maxFrameBytes)
		if err != nil {
			return written, err
		}
		if err := c.sendFn(ctx, raw); err != nil {
			mu.Lock()
			to := timedOut
			mu.Unlock()
			if to {
				return written, os.ErrDeadlineExceeded
			}
			select {
			case <-c.closedCh:
				return written, net.ErrClosed
			default:
				return written, err
			}
		}
		written += chunkLen
		b = b[chunkLen:]
		if len(b) == 0 {
			break
		}
	}
	return written, nil
}

// Close closes the virtual tunnel connection.
func (c *TunnelConn) Close() error {
	c.closeOnce.Do(func() {
		close(c.closedCh)
		if c.onClose != nil {
			c.onClose()
		}
	})
	return nil
}

// LocalAddr returns the local peer's tunnel address.
func (c *TunnelConn) LocalAddr() net.Addr { return tunnelAddr(c.localPK) }

// RemoteAddr returns the remote peer's tunnel address.
func (c *TunnelConn) RemoteAddr() net.Addr { return tunnelAddr(c.remotePK) }

// SetDeadline sets both read and write deadlines.
func (c *TunnelConn) SetDeadline(t time.Time) error {
	c.readDeadline.set(t)
	c.writeDeadline.set(t)
	return nil
}

// SetReadDeadline sets the read deadline.
func (c *TunnelConn) SetReadDeadline(t time.Time) error {
	c.readDeadline.set(t)
	return nil
}

// SetWriteDeadline sets the write deadline.
func (c *TunnelConn) SetWriteDeadline(t time.Time) error {
	c.writeDeadline.set(t)
	return nil
}
