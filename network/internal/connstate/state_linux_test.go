//go:build linux && amd64

package connstate

import (
	"bytes"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"

	"golang.org/x/sys/unix"

	"gopoll/network/codec"
	"gopoll/network/connection"
	"gopoll/network/handler"
	neterr "gopoll/network/internal/errors"
	"gopoll/network/option"
	"gopoll/network/packet"
)

type queueOwner struct {
	mu           sync.Mutex
	tasks        []func()
	enabled      atomic.Int32
	disabled     atomic.Int32
	closed       atomic.Int32
	readEnabled  atomic.Int32
	readDisabled atomic.Int32
	pending      atomic.Int64
}

func (q *queueOwner) submit(fn func()) error {
	q.mu.Lock()
	q.tasks = append(q.tasks, fn)
	q.mu.Unlock()
	return nil
}

func (q *queueOwner) ops() Callbacks {
	return Callbacks{
		Submit: q.submit,
		EnableWrite: func(*State) error {
			q.enabled.Add(1)
			return nil
		},
		DisableWrite: func(*State) error {
			q.disabled.Add(1)
			return nil
		},
		EnableRead: func(*State) error {
			q.readEnabled.Add(1)
			return nil
		},
		DisableRead: func(*State) error {
			q.readDisabled.Add(1)
			return nil
		},
		OnPendingDelta: func(d int64) {
			q.pending.Add(d)
		},
		Close: func(s *State, _ error) error {
			q.closed.Add(1)
			s.CloseDirect()
			return nil
		},
	}
}

type connRegKey struct {
	loopID uint64
	id     connection.ID
}

var testRegistry sync.Map // connRegKey -> *State

func init() {
	SetRouter(func(loopID uint64, id connection.ID, generation connection.Generation, task func(*State)) error {
		value, ok := testRegistry.Load(connRegKey{loopID: loopID, id: id})
		if !ok {
			return neterr.ErrClosed
		}
		s := value.(*State)
		if s.Generation() != generation {
			return nil
		}
		return s.ops.Submit(func() { task(s) })
	})
}

func newState(t *testing.T, fd int, q *queueOwner) *State {
	t.Helper()
	opt := option.DefaultNetworkOption().Normalize()
	s := NewState(fd, 1, 11, 17, connection.RoleAccepted, q.ops(), codec.NewLengthFieldCodec(1024, 1024), opt)
	s.PublishPending()
	testRegistry.Store(connRegKey{loopID: 1, id: 11}, s)
	return s
}

func drainOne(t *testing.T, q *queueOwner) {
	t.Helper()
	q.mu.Lock()
	if len(q.tasks) != 1 {
		q.mu.Unlock()
		t.Fatalf("queued tasks = %d, want 1", len(q.tasks))
	}
	fn := q.tasks[0]
	q.tasks = nil
	q.mu.Unlock()
	fn()
}

func TestRefPhysicalLayoutContainsOnlyIdentityScalars(t *testing.T) {
	typ := reflect.TypeOf(Ref{})
	if typ.NumField() != 4 {
		t.Fatalf("Ref fields = %d, want 4 identity scalars", typ.NumField())
	}
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i)
		switch field.Type.Kind() {
		case reflect.Uint8, reflect.Uint64:
		default:
			t.Fatalf("Ref field %s has unsafe kind %s", field.Name, field.Type.Kind())
		}
	}
	for _, forbidden := range []reflect.Kind{
		reflect.Pointer, reflect.UnsafePointer, reflect.Interface, reflect.Func,
		reflect.Slice, reflect.Map, reflect.Chan, reflect.Array, reflect.Struct,
	} {
		for i := 0; i < typ.NumField(); i++ {
			if typ.Field(i).Type.Kind() == forbidden {
				t.Fatalf("Ref contains forbidden field kind %s", forbidden)
			}
		}
	}
}

func TestRefMetadataAndAsyncWriteClose(t *testing.T) {
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("Socketpair: %v", err)
	}
	defer unix.Close(fds[0])
	defer unix.Close(fds[1])
	q := &queueOwner{}
	s := newState(t, fds[0], q)
	ref := s.Ref()
	if ref.ID() != connection.ID(11) || ref.Generation() != connection.Generation(17) || ref.Role() != connection.RoleAccepted {
		t.Fatalf("metadata = %d/%d/%d", ref.ID(), ref.Generation(), ref.Role())
	}
	payload := []byte("before")
	if err := ref.WritePacket(7, payload); err != nil {
		t.Fatalf("WritePacket: %v", err)
	}
	copy(payload, "after!")
	var probe [1]byte
	if _, err := unix.Read(fds[1], probe[:]); !errors.Is(err, unix.EAGAIN) {
		t.Fatalf("external WritePacket performed direct write: %v", err)
	}
	drainOne(t, q)
	buf := make([]byte, 64)
	n, err := unix.Read(fds[1], buf)
	if err != nil || !bytes.Contains(buf[:n], []byte("before")) {
		t.Fatalf("owner write = %d/%v/%q", n, err, buf[:max(n, 0)])
	}
	if err := ref.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if s.IsClosed() {
		t.Fatal("external Close performed direct close")
	}
	drainOne(t, q)
	if !s.IsClosed() || q.closed.Load() != 1 {
		t.Fatalf("owner close state/calls = %v/%d", s.IsClosed(), q.closed.Load())
	}
	// After close, WritePacket still routes to the owning loop (submit
	// succeeds) but the queued task observes closed state and silently
	// no-ops instead of returning ErrClosed synchronously.
	if err := ref.WritePacket(8, nil); err != nil {
		t.Fatalf("WritePacket after close should submit successfully, got %v", err)
	}
	drainOne(t, q)
}

func TestRefPendingBytesSnapshot(t *testing.T) {
	q := &queueOwner{}
	s := newState(t, -1, q)
	s.appendOutbound([]byte("pending"))
	if got := s.Ref().PendingBytes(); got != 7 {
		t.Fatalf("PendingBytes = %d, want 7", got)
	}
	s.CloseDirect()
	if got := s.Ref().PendingBytes(); got != 0 {
		t.Fatalf("closed PendingBytes = %d, want 0", got)
	}
}

// TestWriteNonblockingEAGAINNoPanic guards against a bug where
// writeNonblocking returned unix.Write's raw n (-1 on EAGAIN) instead of 0.
// WritePacketDirect's `encoded[n:]` slice on a negative n would panic, and
// Flush's `n == 0` check would otherwise loop forever on n == -1. This test
// fills the socket send buffer so the very first direct write attempt (which
// only happens while outbound is empty) hits EAGAIN with zero bytes written,
// and asserts the packet is queued to outbound and write interest is armed
// instead of panicking.
func TestWriteNonblockingEAGAINNoPanic(t *testing.T) {
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("Socketpair: %v", err)
	}
	defer unix.Close(fds[0])
	defer unix.Close(fds[1])

	// Shrink the send buffer so it saturates quickly, and never read from the
	// peer so the kernel buffer stays full.
	if err := unix.SetsockoptInt(fds[0], unix.SOL_SOCKET, unix.SO_SNDBUF, 4096); err != nil {
		t.Fatalf("SetsockoptInt SNDBUF: %v", err)
	}

	// Saturate the send buffer directly until EAGAIN, so State's own direct
	// write attempt below is guaranteed to observe a fully-full buffer.
	filler := make([]byte, 4096)
	for {
		_, werr := unix.Write(fds[0], filler)
		if errors.Is(werr, unix.EAGAIN) || errors.Is(werr, unix.EWOULDBLOCK) {
			break
		}
		if werr != nil {
			t.Fatalf("filler Write: %v", werr)
		}
	}

	q := &queueOwner{}
	s := newState(t, fds[0], q)

	payload := make([]byte, 128)
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("WritePacketDirect panicked: %v", r)
			}
		}()
		if err := s.WritePacketDirect(3, payload); err != nil {
			t.Fatalf("WritePacketDirect: %v", err)
		}
	}()

	if s.PendingBytes() == 0 {
		t.Fatal("expected tail bytes queued to outbound after EAGAIN, got 0 pending bytes")
	}
	if q.enabled.Load() != 1 {
		t.Fatalf("EnableWrite calls = %d, want 1", q.enabled.Load())
	}
}

func TestPacketViewLifetimeUnaffectedByFacade(t *testing.T) {
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("Socketpair: %v", err)
	}
	defer unix.Close(fds[0])
	defer unix.Close(fds[1])
	q := &queueOwner{}
	s := newState(t, fds[0], q)
	frame, err := codec.NewLengthFieldCodec(1024, 1024).Encode(9, []byte("view"))
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if _, err := unix.Write(fds[1], frame); err != nil {
		t.Fatalf("peer Write: %v", err)
	}
	var seen string
	h := handler.HandlerFunc(func(c handler.Connection, p packet.PacketView) {
		seen = string(p.Payload)
		if c.ID() != 11 {
			t.Errorf("handler ID = %d", c.ID())
		}
	})
	more, err := s.ReadAndDispatch(h, make([]byte, 64), 64, 8, false)
	if err != nil || more || seen != "view" {
		t.Fatalf("dispatch = %v/%v/%q", more, err, seen)
	}
}

// TestFlushWritevBatchesMultipleFrames verifies that Flush drains a multi-frame
// outbound buffer via writev(2) in one syscall: appending several frames and
// flushing once must deliver them all to the peer concatenated, regardless of
// how many blocks the buffer split them into.
func TestFlushWritevBatchesMultipleFrames(t *testing.T) {
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("Socketpair: %v", err)
	}
	defer unix.Close(fds[0])
	defer unix.Close(fds[1])

	// Force the outbound buffer to split frames across several small blocks so
	// that writev actually gathers multiple iovecs.
	opt := option.DefaultNetworkOption().Normalize()
	opt.Buffer.WriteBufferSize = 4
	q := &queueOwner{}
	s := NewState(fds[0], 1, 11, 17, connection.RoleAccepted, q.ops(),
		codec.NewLengthFieldCodec(opt.Buffer.MaxPacketSize, opt.Buffer.MaxFrameSize), opt)

	frames := [][]byte{
		[]byte("AA"),
		[]byte("BB"),
		[]byte("CC"),
	}
	for _, f := range frames {
		s.appendOutbound(f)
	}
	more, err := s.Flush(256 * 1024)
	if err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if more {
		t.Fatalf("Flush more = true, want false after draining small buffer")
	}
	buf := make([]byte, 256)
	n, rerr := unix.Read(fds[1], buf)
	if rerr != nil {
		t.Fatalf("peer Read: %v", rerr)
	}
	if string(buf[:n]) != "AABBCC" {
		t.Fatalf("writev did not deliver all frames in order: %q", buf[:n])
	}
	if !s.outbound.Empty() {
		t.Fatalf("outbound not empty after flush")
	}
}

// TestSlowConsumerHighToLowRecovery verifies the conn-level backpressure state
// machine: appending bytes past the high watermark pauses reads (DisableRead),
// and draining below the low watermark resumes reads (EnableRead).
func TestSlowConsumerHighToLowRecovery(t *testing.T) {
	opt := option.DefaultNetworkOption().Normalize()
	opt.Backpressure.ConnHighWatermark = 100
	opt.Backpressure.ConnLowWatermark = 40
	opt.Backpressure.ConnHardLimit = 1000
	q := &queueOwner{}
	s := NewState(-1, 1, 11, 17, connection.RoleAccepted, q.ops(),
		codec.NewLengthFieldCodec(opt.Buffer.MaxPacketSize, opt.Buffer.MaxFrameSize), opt)

	// Below high watermark: no read pause.
	s.appendOutbound(make([]byte, 50))
	if q.readDisabled.Load() != 0 {
		t.Fatalf("readDisabled = %d before high watermark, want 0", q.readDisabled.Load())
	}

	// Cross high watermark: reads must pause.
	s.appendOutbound(make([]byte, 60))
	if q.readDisabled.Load() != 1 {
		t.Fatalf("readDisabled = %d after crossing high watermark, want 1", q.readDisabled.Load())
	}
	if !s.ReadDisabled() {
		t.Fatal("ReadDisabled = false, want true while above high watermark")
	}

	// Drain below low watermark: reads must resume.
	s.consumeOutbound(80)
	if q.readEnabled.Load() != 1 {
		t.Fatalf("readEnabled = %d after draining below low watermark, want 1", q.readEnabled.Load())
	}
	if s.ReadDisabled() {
		t.Fatal("ReadDisabled = true after resuming reads, want false")
	}

	// The loop-level pending counter must track deltas.
	if got := q.pending.Load(); got != 30 {
		t.Fatalf("pending delta = %d, want 30 (50+60-80)", got)
	}
}

// TestHardLimitClosesSlowConn verifies that exceeding the conn hard limit on
// enqueue causes WritePacketDirect to report closed so the owning loop tears
// the slow connection down.
func TestHardLimitClosesSlowConn(t *testing.T) {
	opt := option.DefaultNetworkOption().Normalize()
	opt.Backpressure.ConnHighWatermark = 10
	opt.Backpressure.ConnLowWatermark = 5
	opt.Backpressure.ConnHardLimit = 20
	q := &queueOwner{}
	s := NewState(-1, 1, 11, 17, connection.RoleAccepted, q.ops(),
		codec.NewLengthFieldCodec(opt.Buffer.MaxPacketSize, opt.Buffer.MaxFrameSize), opt)

	// Fill the outbound so direct write is bypassed (outbound non-empty) and
	// the hard-limit check fires on the next enqueue.
	s.appendOutbound(make([]byte, 15))
	if err := s.WritePacketDirect(1, make([]byte, 100)); err != neterr.ErrClosed {
		t.Fatalf("WritePacketDirect at hard limit = %v, want ErrClosed", err)
	}
}
