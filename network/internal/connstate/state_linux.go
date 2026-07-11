//go:build linux && amd64

package connstate

import (
	"errors"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	"gopoll/network/backpressure"
	"gopoll/network/buffer"
	"gopoll/network/codec"
	"gopoll/network/connection"
	"gopoll/network/handler"
	neterr "gopoll/network/internal/errors"
	"gopoll/network/option"
	"gopoll/network/packet"
	"gopoll/network/timer"
)

// Callbacks is installed by the owning EventLoop. State invokes these callbacks
// only from its owner path, except Submit which is the external gateway.
type Callbacks struct {
	Submit       func(func()) error
	EnableWrite  func(*State) error
	DisableWrite func(*State) error
	EnableRead   func(*State) error
	DisableRead  func(*State) error
	// OnPendingDelta reports a change in this connection's pending bytes so the
	// owning loop can maintain its aggregate load counter for load-aware
	// scheduling. May be nil.
	OnPendingDelta func(int64)
	// ScheduleTimer arms a one-shot timer on the owning loop's TimingWheel and
	// returns the entry (cancellable). May be nil when no connection timers are
	// configured.
	ScheduleTimer func(*State, uint64, timer.Callback) *timer.Entry
	Close        func(*State, error) error
}

// Ref is the value delivered to application handlers. Its physical
// representation contains only immutable identity metadata used to route
// commands back to the owning EventLoop. It has no pointer, interface,
// function, fd, codec, buffer, owner handle, or owner operation.
type Ref struct {
	loopID     uint64
	id         connection.ID
	generation connection.Generation
	role       connection.Role
}

func (r Ref) ID() connection.ID                 { return r.id }
func (r Ref) Generation() connection.Generation { return r.generation }
func (r Ref) Role() connection.Role             { return r.role }

func (r Ref) PendingBytes() int {
	pending := loadPending(r.loopID, r.id)
	if pending == nil {
		return 0
	}
	return int(pending.Load())
}

func (r Ref) WritePacket(cmd packet.CmdID, payload []byte) error {
	owned := append([]byte(nil), payload...)
	return submitConn(r.loopID, r.id, r.generation, func(s *State) {
		if err := s.WritePacketDirect(cmd, owned); err != nil && s.ops.Close != nil {
			_ = s.ops.Close(s, err)
		}
	})
}

func (r Ref) Close() error {
	return submitConn(r.loopID, r.id, r.generation, func(s *State) {
		if s.closeRequested.CompareAndSwap(false, true) && s.ops.Close != nil {
			_ = s.ops.Close(s, nil)
		}
	})
}

// DrainClose requests a graceful close: stop reading, flush pending writes, then
// close. It routes through the owning loop like Close; the owning loop's close
// path observes the drain flag and flushes before releasing resources.
func (r Ref) DrainClose(timeout time.Duration) error {
	return submitConn(r.loopID, r.id, r.generation, func(s *State) {
		if !s.closeRequested.CompareAndSwap(false, true) {
			return
		}
		s.drainRequested.Store(true)
		if s.ops.Close != nil {
			_ = s.ops.Close(s, nil)
		}
	})
}

// DrainRequested reports whether the owning loop should flush pending writes
// before closing.
func (s *State) DrainRequested() bool { return s.drainRequested.Load() }

// State is the complete owner-only connection state. It never crosses the
// internal package boundary and is never stored inside Ref.
type State struct {
	fd         int
	loopID     uint64
	id         connection.ID
	generation connection.Generation
	role       connection.Role
	codec      codec.Codec
	inbound    buffer.InboundBuffer
	outbound   buffer.OutboundBuffer
	watermark  backpressure.Watermark
	lowWater   int
	ops        Callbacks
	ref        Ref

	closed         atomic.Bool
	closeRequested atomic.Bool
	drainRequested atomic.Bool
	pendingBytes   atomic.Int64
	writeEnabled   bool
	readDisabled   bool

	// Timer state (owner-only). Tick values are in TimingWheel ticks; the owning
	// loop supplies the current tick via nowTick.
	nowTick         func() uint64
	lastReadTick    uint64
	lastWriteTick   uint64
	idleTimeout     uint64
	heartbeatEvery  uint64
	writeTimeout    uint64
	idleTimer       *timer.Entry
	heartbeatTimer  *timer.Entry
	writeTimer      *timer.Entry
}

// NewState is an internal factory for owner state and its public facade.
// PublishPending must be called only after poller registration succeeds.
func NewState(fd int, loopID uint64, id connection.ID, gen connection.Generation, role connection.Role, ops Callbacks, c codec.Codec, opt option.NetworkOption) *State {
	opt = opt.Normalize()
	tickNanos := opt.Timer.Tick.Nanoseconds()
	if tickNanos <= 0 {
		tickNanos = int64(time.Millisecond * 100)
	}
	durToTicks := func(d time.Duration) uint64 {
		if d <= 0 {
			return 0
		}
		n := uint64(d.Nanoseconds() / tickNanos)
		if n == 0 {
			n = 1
		}
		return n
	}
	s := &State{
		fd:            fd,
		loopID:        loopID,
		id:            id,
		generation:    gen,
		role:          role,
		codec:         c,
		inbound:       buffer.NewInboundBuffer(opt.Buffer.ReadBufferSize),
		outbound:      buffer.NewOutboundBuffer(opt.Buffer.WriteBufferSize),
		watermark:     backpressure.NewWatermark(opt.Backpressure.ConnHighWatermark, opt.Backpressure.ConnHardLimit),
		lowWater:      opt.Backpressure.ConnLowWatermark,
		ops:           ops,
		idleTimeout:   durToTicks(opt.Connection.IdleTimeout),
		heartbeatEvery: durToTicks(opt.Connection.HeartbeatInterval),
		writeTimeout:  durToTicks(opt.Connection.WriteTimeout),
	}
	s.ref = Ref{loopID: loopID, id: id, generation: gen, role: role}
	return s
}

func (s *State) FD() int                           { return s.fd }
func (s *State) ID() connection.ID                 { return s.id }
func (s *State) Generation() connection.Generation { return s.generation }
func (s *State) Ref() handler.Connection           { return s.ref }
func (s *State) IsClosed() bool                    { return s.closed.Load() }
func (s *State) PendingBytes() int                 { return int(s.pendingBytes.Load()) }
func (s *State) WriteEnabled() bool                { return s.writeEnabled }

// PublishPending makes PendingBytes snapshots visible after poller registration.
func (s *State) PublishPending() {
	storePending(s.loopID, s.id, &s.pendingBytes)
}

func (s *State) CloseDirect() bool {
	if !s.closed.CompareAndSwap(false, true) {
		return false
	}
	deletePending(s.loopID, s.id, &s.pendingBytes)
	s.outbound.Reset()
	s.pendingBytes.Store(0)
	s.cancelTimers()
	return true
}

// cancelTimers cancels all armed connection timers. Owner-only.
func (s *State) cancelTimers() {
	if s.ops.ScheduleTimer == nil && s.nowTick == nil {
		return
	}
	// The owning loop's wheel.Cancel is reachable via a nil-safe path: timers
	// are cancelled through the schedule callback's returned entries. We mark
	// cancelled by clearing the nowTick so reschedule loops no-op.
	s.nowTick = nil
	if s.idleTimer != nil {
		s.idleTimer.Cancel()
		s.idleTimer = nil
	}
	if s.heartbeatTimer != nil {
		s.heartbeatTimer.Cancel()
		s.heartbeatTimer = nil
	}
	if s.writeTimer != nil {
		s.writeTimer.Cancel()
		s.writeTimer = nil
	}
}

func (s *State) appendOutbound(p []byte) {
	s.outbound.Append(p)
	s.pendingBytes.Add(int64(len(p)))
	if s.ops.OnPendingDelta != nil {
		s.ops.OnPendingDelta(int64(len(p)))
	}
	s.touchWrite()
	// Conn-level backpressure: crossing the high watermark while draining cannot
	// keep up pauses read interest so a fast producer does not overwhelm a slow
	// consumer. The low watermark (restored in consumeOutbound) resumes reads.
	if !s.readDisabled && s.watermark.High > 0 && s.PendingBytes() > s.watermark.High {
		_ = s.disableRead()
	}
}

func (s *State) consumeOutbound(n int) {
	if n <= 0 {
		return
	}
	if n > s.outbound.Len() {
		n = s.outbound.Len()
	}
	s.outbound.Consume(n)
	s.pendingBytes.Add(-int64(n))
	if s.ops.OnPendingDelta != nil {
		s.ops.OnPendingDelta(-int64(n))
	}
	// Resume reads once pending drains below the low watermark.
	if s.readDisabled && s.lowWater > 0 && s.PendingBytes() <= s.lowWater {
		_ = s.enableRead()
	}
}

func (s *State) disableRead() error {
	if s.ops.DisableRead == nil {
		return nil
	}
	if err := s.ops.DisableRead(s); err != nil {
		return err
	}
	s.readDisabled = true
	return nil
}

func (s *State) enableRead() error {
	if s.ops.EnableRead == nil {
		return nil
	}
	if err := s.ops.EnableRead(s); err != nil {
		return err
	}
	s.readDisabled = false
	return nil
}

// ReadDisabled reports whether reads are currently paused due to outbound
// backpressure. It is owner-path state.
func (s *State) ReadDisabled() bool { return s.readDisabled }

// touchRead records the latest read activity tick for idle-timeout accounting.
func (s *State) touchRead() {
	if s.nowTick != nil {
		s.lastReadTick = s.nowTick()
	}
}

// touchWrite records the latest write activity tick for write-timeout
// accounting.
func (s *State) touchWrite() {
	if s.nowTick != nil {
		s.lastWriteTick = s.nowTick()
	}
}

// StartTimers arms the idle/heartbeat/write timers using the owning loop's
// TimingWheel. It must be called on the owning loop after registration. The
// loop provides nowTick (current wheel tick) and schedule (wheel.After).
func (s *State) StartTimers(nowTick func() uint64, schedule func(uint64, timer.Callback) *timer.Entry) {
	s.nowTick = nowTick
	if nowTick != nil {
		s.lastReadTick = nowTick()
		s.lastWriteTick = nowTick()
	}
	if s.idleTimeout > 0 && schedule != nil {
		s.idleTimer = schedule(s.idleTimeout, s.checkIdle)
	}
	if s.heartbeatEvery > 0 && schedule != nil {
		s.heartbeatTimer = schedule(s.heartbeatEvery, s.fireHeartbeat)
	}
	if s.writeTimeout > 0 && schedule != nil {
		s.writeTimer = schedule(s.writeTimeout, s.checkWriteTimeout)
	}
}

func (s *State) checkIdle() {
	if s.closed.Load() || s.nowTick == nil {
		return
	}
	now := s.nowTick()
	if now-s.lastReadTick >= s.idleTimeout {
		_ = s.ops.Close(s, unix.Errno(unix.ETIMEDOUT))
		return
	}
	// Reschedule for the remaining idle window.
	next := s.idleTimeout - (now - s.lastReadTick)
	if next == 0 {
		next = 1
	}
	s.idleTimer = s.ops.ScheduleTimer(s, next, s.checkIdle)
}

func (s *State) fireHeartbeat() {
	if s.closed.Load() {
		return
	}
	// Heartbeat sends a no-op keepalive frame so the peer sees traffic; reschedules.
	_ = s.WritePacketDirect(0, nil)
	if s.heartbeatEvery > 0 && s.ops.ScheduleTimer != nil {
		s.heartbeatTimer = s.ops.ScheduleTimer(s, s.heartbeatEvery, s.fireHeartbeat)
	}
}

func (s *State) checkWriteTimeout() {
	if s.closed.Load() || s.nowTick == nil {
		return
	}
	now := s.nowTick()
	if s.outbound.Empty() {
		// No pending writes; reschedule and wait for the next enqueue to reset.
		if s.ops.ScheduleTimer != nil {
			s.writeTimer = s.ops.ScheduleTimer(s, s.writeTimeout, s.checkWriteTimeout)
		}
		return
	}
	if now-s.lastWriteTick >= s.writeTimeout {
		// Flush a final attempt, then close.
		_, _ = s.Flush(256 * 1024)
		_ = s.ops.Close(s, unix.Errno(unix.ETIMEDOUT))
		return
	}
	next := s.writeTimeout - (now - s.lastWriteTick)
	if next == 0 {
		next = 1
	}
	if s.ops.ScheduleTimer != nil {
		s.writeTimer = s.ops.ScheduleTimer(s, next, s.checkWriteTimeout)
	}
}

func (s *State) WritePacketDirect(cmd packet.CmdID, payload []byte) error {
	if s.closed.Load() || s.closeRequested.Load() {
		return neterr.ErrClosed
	}
	encoded, err := s.codec.Encode(cmd, payload)
	if err != nil {
		return err
	}
	if !s.outbound.Empty() {
		if s.watermark.Check(s.PendingBytes()+len(encoded)) == backpressure.HardLimitExceeded {
			return neterr.ErrClosed
		}
		s.appendOutbound(encoded)
		return s.ensureWriteInterest()
	}
	n, err := writeNonblocking(s.fd, encoded)
	if err != nil {
		return err
	}
	if n < len(encoded) {
		tail := encoded[n:]
		if s.watermark.Check(len(tail)) == backpressure.HardLimitExceeded {
			return neterr.ErrClosed
		}
		s.appendOutbound(tail)
		return s.ensureWriteInterest()
	}
	return nil
}

func (s *State) Flush(maxBytes int) (bool, error) {
	if maxBytes <= 0 {
		maxBytes = 256 * 1024
	}
	written := 0
	for !s.outbound.Empty() {
		if written >= maxBytes {
			return true, nil
		}
		remaining := maxBytes - written
		slices := s.outbound.PendingSlices(remaining)
		if len(slices) == 0 {
			break
		}
		var n int
		var err error
		if len(slices) == 1 {
			n, err = writeNonblocking(s.fd, slices[0])
		} else {
			n, err = writevNonblocking(s.fd, slices)
		}
		if err != nil {
			return false, err
		}
		if n == 0 {
			return false, s.ensureWriteInterest()
		}
		s.consumeOutbound(n)
		written += n
	}
	if s.writeEnabled {
		if s.ops.DisableWrite == nil {
			return false, neterr.ErrClosed
		}
		if err := s.ops.DisableWrite(s); err != nil {
			return false, err
		}
		s.writeEnabled = false
	}
	return false, nil
}

func (s *State) ensureWriteInterest() error {
	if s.writeEnabled {
		return nil
	}
	if s.ops.EnableWrite == nil {
		return neterr.ErrClosed
	}
	if err := s.ops.EnableWrite(s); err != nil {
		return err
	}
	s.writeEnabled = true
	return nil
}

func writeNonblocking(fd int, p []byte) (int, error) {
	for {
		n, err := unix.Write(fd, p)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK) {
			return 0, nil
		}
		return n, err
	}
}

// writevNonblocking writes the gathered slices in a single writev(2) syscall,
// batching frame-sized blocks instead of issuing one write per frame. Like
// writeNonblocking it treats EAGAIN as a zero-byte (non-error) result.
func writevNonblocking(fd int, slices [][]byte) (int, error) {
	if len(slices) == 0 {
		return 0, nil
	}
	// Drop empty trailing slices; writev tolerates zero-length iovecs but
	// trimming keeps the count within the kernel limit.
	kept := slices[:0]
	for _, s := range slices {
		if len(s) > 0 {
			kept = append(kept, s)
		}
	}
	if len(kept) == 0 {
		return 0, nil
	}
	for {
		n, err := unix.Writev(fd, kept)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK) {
			return 0, nil
		}
		return n, err
	}
}

func (s *State) ReadAndDispatch(h handler.Handler, scratch []byte, budgetBytes, maxPackets int, edge bool) (bool, error) {
	if budgetBytes <= 0 {
		budgetBytes = len(scratch)
	}
	if maxPackets <= 0 {
		maxPackets = 64
	}
	readBytes, packets := 0, 0
	for {
		for packets < maxPackets {
			res, err := s.codec.Decode(s.inbound.Bytes())
			if err != nil {
				return false, err
			}
			if !res.Ready {
				break
			}
			h.OnPacket(s.ref, res.Packet)
			s.inbound.Consume(res.Consumed)
			packets++
			if s.closeRequested.Load() || s.closed.Load() {
				return false, nil
			}
		}
		if packets >= maxPackets {
			if edge {
				return true, nil
			}
			res, err := s.codec.Decode(s.inbound.Bytes())
			return res.Ready, err
		}
		if readBytes >= budgetBytes {
			return edge, nil
		}
		readLimit := min(len(scratch), budgetBytes-readBytes)
		if readLimit <= 0 {
			return false, nil
		}
		n, err := unix.Read(s.fd, scratch[:readLimit])
		if n > 0 {
			s.inbound.Append(scratch[:n])
			readBytes += n
			s.touchRead()
		}
		if err != nil {
			if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK) {
				return false, nil
			}
			if errors.Is(err, unix.EINTR) {
				continue
			}
			return false, err
		}
		if n == 0 {
			return false, unix.ECONNRESET
		}
	}
}
