//go:build linux && amd64

package conn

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

// Callbacks is installed by the owning EventLoop. Conn invokes these callbacks
// only from its owner path, except Submit which is the external gateway.
type Callbacks struct {
	Submit       func(func()) error
	EnableWrite  func(*Conn) error
	DisableWrite func(*Conn) error
	ResumeRead   func(*Conn) error
	PauseRead  func(*Conn) error
	// OnPendingDelta reports a change in this connection's pending bytes so the
	// owning loop can maintain its aggregate load counter for load-aware
	// scheduling. May be nil.
	OnPendingDelta func(int64)
	// ScheduleTimer arms a one-shot timer on the owning loop's TimingWheel and
	// returns the entry (cancellable). May be nil when no connection timers are
	// configured.
	ScheduleTimer func(*Conn, uint64, timer.Callback) *timer.Entry
	Close        func(*Conn, error) error
}

// Handle is the value delivered to application handlers. Its physical
// representation contains only immutable identity metadata used to route
// commands back to the owning EventLoop. It has no pointer, interface,
// function, fd, codec, buffer, owner handle, or owner operation.
type Handle struct {
	loopID     uint64
	id         connection.ID
	generation connection.Generation
	role       connection.Role
}

func (r Handle) ID() connection.ID                 { return r.id }
func (r Handle) Generation() connection.Generation { return r.generation }
func (r Handle) Role() connection.Role             { return r.role }

func (r Handle) PendingBytes() int {
	pending := loadPending(r.loopID, r.id)
	if pending == nil {
		return 0
	}
	return int(pending.Load())
}

func (r Handle) WritePacket(cmd packet.CmdID, payload []byte) error {
	owned := append([]byte(nil), payload...)
	return submitConn(r.loopID, r.id, r.generation, func(s *Conn) {
		if err := s.WritePacketDirect(cmd, owned); err != nil && s.loop.Close != nil {
			_ = s.loop.Close(s, err)
		}
	})
}

// WriteDirect performs an inline write when the calling handler is on the
// owning loop (activeConn matches this Handle). It falls back to the async
// WritePacket path when called from any other context. No payload copy is done
// on the inline path — the handler must ensure the payload remains valid until
// WriteDirect returns (which it does, as OnPacket's PacketView is alive for the
// handler's duration).
func (r Handle) WriteDirect(cmd packet.CmdID, payload []byte) error {
	if owner := activeConn.Load(); owner != nil &&
		owner.ID() == r.id &&
		owner.Generation() == r.generation {
		return owner.WritePacketDirect(cmd, payload)
	}
	return r.WritePacket(cmd, payload)
}

func (r Handle) Close() error {
	return submitConn(r.loopID, r.id, r.generation, func(s *Conn) {
		if s.closeRequested.CompareAndSwap(false, true) && s.loop.Close != nil {
			_ = s.loop.Close(s, nil)
		}
	})
}

// DrainClose requests a graceful close: stop reading, flush pending writes, then
// close. It routes through the owning loop like Close; the owning loop's close
// path observes the drain flag and flushes before releasing resources.
func (r Handle) DrainClose(timeout time.Duration) error {
	return submitConn(r.loopID, r.id, r.generation, func(s *Conn) {
		if !s.closeRequested.CompareAndSwap(false, true) {
			return
		}
		s.drainRequested.Store(true)
		if s.loop.Close != nil {
			_ = s.loop.Close(s, nil)
		}
	})
}

// DrainRequested reports whether the owning loop should flush pending writes
// before closing.
func (s *Conn) DrainRequested() bool { return s.drainRequested.Load() }

// concreteCodecFor returns a typed *LengthFieldCodec if c is the default
// codec, otherwise nil so hot-path callers fall back to the Codec interface.
func concreteCodecFor(c codec.Codec) *codec.LengthFieldCodec {
	if lfc, ok := c.(*codec.LengthFieldCodec); ok {
		return lfc
	}
	return nil
}

// Conn is the complete owner-only connection state. It never crosses the
// internal package boundary and is never stored inside Handle.
type Conn struct {
	fd         int
	loopID     uint64
	id         connection.ID
	generation connection.Generation
	role       connection.Role
	codec      codec.Codec
	// concreteCodec is a typed shortcut to the codec when it is a
	// *LengthFieldCodec (the default). Hot-path Decode/EncodeTo calls use
	// this concrete method — no interface dispatching — falling back to the
	// codec.Codec interface for custom (non-length-field) codecs.
	concreteCodec *codec.LengthFieldCodec
	inbound       buffer.InboundBuffer
	outbound   buffer.OutboundBuffer
	watermark  backpressure.Watermark
	lowWater   int
	loop        Callbacks
	handle        Handle

	closed         atomic.Bool
	closeRequested atomic.Bool
	drainRequested atomic.Bool
	pendingBytes   atomic.Int64
	writeArmed   bool
	readPaused   bool

	// scratch is a per-connection reusable encode buffer. The owning loop encodes
	// a frame into it via EncodeInto, then writes it with writeNonblocking. It
	// grows once and is reused, so the steady-state encode path is zero-alloc.
	scratch []byte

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

// New is an internal factory for a Conn and its Handle. Publish must be
// called only after poller registration succeeds.
func New(fd int, loopID uint64, id connection.ID, gen connection.Generation, role connection.Role, cb Callbacks, c codec.Codec, opt option.NetworkOption) *Conn {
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
	s := &Conn{
		fd:            fd,
		loopID:        loopID,
		id:            id,
		generation:    gen,
		role:          role,
		codec:         c,
		concreteCodec: concreteCodecFor(c),
		inbound:       buffer.NewInbound(opt.Buffer.ReadBufferSize),
		outbound:      buffer.NewOutbound(opt.Buffer.WriteBufferSize),
		watermark:     backpressure.NewWatermark(opt.Backpressure.ConnHighWatermark, opt.Backpressure.ConnHardLimit),
		lowWater:      opt.Backpressure.ConnLowWatermark,
		loop:          cb,
		idleTimeout:   durToTicks(opt.Connection.IdleTimeout),
		heartbeatEvery: durToTicks(opt.Connection.HeartbeatInterval),
		writeTimeout:  durToTicks(opt.Connection.WriteTimeout),
	}
	s.handle = Handle{loopID: loopID, id: id, generation: gen, role: role}
	return s
}

func (s *Conn) FD() int                           { return s.fd }
func (s *Conn) ID() connection.ID                 { return s.id }
func (s *Conn) Generation() connection.Generation { return s.generation }
func (s *Conn) Handle() handler.Connection        { return s.handle }
func (s *Conn) IsClosed() bool                    { return s.closed.Load() }
func (s *Conn) PendingBytes() int                 { return int(s.pendingBytes.Load()) }
func (s *Conn) WriteArmed() bool                  { return s.writeArmed }

// Publish makes PendingBytes snapshots visible after poller registration.
func (s *Conn) Publish() {
	storePending(s.loopID, s.id, &s.pendingBytes)
}

func (s *Conn) CloseDirect() bool {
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
func (s *Conn) cancelTimers() {
	if s.loop.ScheduleTimer == nil && s.nowTick == nil {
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

func (s *Conn) appendOutbound(p []byte) {
	s.outbound.Append(p)
	s.applyWrite(len(p))
}

// applyWrite accounts for n newly-buffered outbound bytes: pending counters,
// write-tick bookkeeping, and conn-level read-pause when crossing the high
// watermark. Used by both appendOutbound (legacy copy path) and the direct
// encode-into-outbound path in WritePacketDirect.
func (s *Conn) applyWrite(n int) {
	s.pendingBytes.Add(int64(n))
	if s.loop.OnPendingDelta != nil {
		s.loop.OnPendingDelta(int64(n))
	}
	s.touchWrite()
	if !s.readPaused && s.watermark.High > 0 && s.PendingBytes() > s.watermark.High {
		_ = s.disableRead()
	}
}

func (s *Conn) consumeOutbound(n int) {
	if n <= 0 {
		return
	}
	if n > s.outbound.Len() {
		n = s.outbound.Len()
	}
	s.outbound.Consume(n)
	s.pendingBytes.Add(-int64(n))
	if s.loop.OnPendingDelta != nil {
		s.loop.OnPendingDelta(-int64(n))
	}
	// Resume reads once pending drains below the low watermark.
	if s.readPaused && s.lowWater > 0 && s.PendingBytes() <= s.lowWater {
		_ = s.enableRead()
	}
}

func (s *Conn) disableRead() error {
	if s.loop.PauseRead == nil {
		return nil
	}
	if err := s.loop.PauseRead(s); err != nil {
		return err
	}
	s.readPaused = true
	return nil
}

func (s *Conn) enableRead() error {
	if s.loop.ResumeRead == nil {
		return nil
	}
	if err := s.loop.ResumeRead(s); err != nil {
		return err
	}
	s.readPaused = false
	return nil
}

// ReadPaused reports whether reads are currently paused due to outbound
// backpressure. It is owner-path state.
func (s *Conn) ReadPaused() bool { return s.readPaused }

// touchRead records the latest read activity tick for idle-timeout accounting.
func (s *Conn) touchRead() {
	if s.nowTick != nil {
		s.lastReadTick = s.nowTick()
	}
}

// touchWrite records the latest write activity tick for write-timeout
// accounting.
func (s *Conn) touchWrite() {
	if s.nowTick != nil {
		s.lastWriteTick = s.nowTick()
	}
}

// StartTimers arms the idle/heartbeat/write timers using the owning loop's
// TimingWheel. It must be called on the owning loop after registration. The
// loop provides nowTick (current wheel tick) and schedule (wheel.After).
func (s *Conn) StartTimers(nowTick func() uint64, schedule func(uint64, timer.Callback) *timer.Entry) {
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

func (s *Conn) checkIdle() {
	if s.closed.Load() || s.nowTick == nil {
		return
	}
	now := s.nowTick()
	if now-s.lastReadTick >= s.idleTimeout {
		_ = s.loop.Close(s, unix.Errno(unix.ETIMEDOUT))
		return
	}
	// Reschedule for the remaining idle window.
	next := s.idleTimeout - (now - s.lastReadTick)
	if next == 0 {
		next = 1
	}
	s.idleTimer = s.loop.ScheduleTimer(s, next, s.checkIdle)
}

func (s *Conn) fireHeartbeat() {
	if s.closed.Load() {
		return
	}
	// Heartbeat sends a no-op keepalive frame so the peer sees traffic; reschedules.
	_ = s.WritePacketDirect(0, nil)
	if s.heartbeatEvery > 0 && s.loop.ScheduleTimer != nil {
		s.heartbeatTimer = s.loop.ScheduleTimer(s, s.heartbeatEvery, s.fireHeartbeat)
	}
}

func (s *Conn) checkWriteTimeout() {
	if s.closed.Load() || s.nowTick == nil {
		return
	}
	now := s.nowTick()
	if s.outbound.Empty() {
		// No pending writes; reschedule and wait for the next enqueue to reset.
		if s.loop.ScheduleTimer != nil {
			s.writeTimer = s.loop.ScheduleTimer(s, s.writeTimeout, s.checkWriteTimeout)
		}
		return
	}
	if now-s.lastWriteTick >= s.writeTimeout {
		// Flush a final attempt, then close.
		_, _ = s.Flush(256 * 1024)
		_ = s.loop.Close(s, unix.Errno(unix.ETIMEDOUT))
		return
	}
	next := s.writeTimeout - (now - s.lastWriteTick)
	if next == 0 {
		next = 1
	}
	if s.loop.ScheduleTimer != nil {
		s.writeTimer = s.loop.ScheduleTimer(s, next, s.checkWriteTimeout)
	}
}

func (s *Conn) WritePacketDirect(cmd packet.CmdID, payload []byte) error {
	if s.closed.Load() || s.closeRequested.Load() {
		return neterr.ErrClosed
	}
	var encodedLen int
	if s.concreteCodec != nil {
		encodedLen = s.concreteCodec.EncodedLen(len(payload))
	} else {
		encodedLen = s.codec.EncodedLen(len(payload))
	}
	// Pre-encode hard-limit check: reject before doing any work so no rollback
	// of a partially-encoded frame is needed.
	if s.watermark.Check(s.PendingBytes()+encodedLen) == backpressure.HardLimitExceeded {
		return neterr.ErrClosed
	}
	// Encode into reusable scratch. EncodeTo is a concrete method call
	// (no interface boxing) — it grows scratch once, then reuses it.
	var n int
	if s.concreteCodec != nil {
		n = s.concreteCodec.EncodeTo(&s.scratch, cmd, payload)
	} else {
		n = s.codec.EncodeTo(&s.scratch, cmd, payload)
	}
	if n == 0 {
		return neterr.ErrPacketTooLarge
	}
	encoded := s.scratch[:n]
	if !s.outbound.Empty() {
		// Prior pending data: this frame queues behind it.
		s.appendOutbound(encoded)
		return s.ensureWriteInterest()
	}
	// Outbound was empty: direct-write the scratch buffer to the fd.
	n, err := writeNonblocking(s.fd, encoded)
	if err != nil {
		return err
	}
	if n < encodedLen {
		tail := encoded[n:]
		if s.watermark.Check(len(tail)) == backpressure.HardLimitExceeded {
			return neterr.ErrClosed
		}
		s.appendOutbound(tail)
		return s.ensureWriteInterest()
	}
	return nil
}


func (s *Conn) Flush(maxBytes int) (bool, error) {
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
	if s.writeArmed {
		if s.loop.DisableWrite == nil {
			return false, neterr.ErrClosed
		}
		if err := s.loop.DisableWrite(s); err != nil {
			return false, err
		}
		s.writeArmed = false
	}
	return false, nil
}

func (s *Conn) ensureWriteInterest() error {
	if s.writeArmed {
		return nil
	}
	if s.loop.EnableWrite == nil {
		return neterr.ErrClosed
	}
	if err := s.loop.EnableWrite(s); err != nil {
		return err
	}
	s.writeArmed = true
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

func (s *Conn) decodeFast(in []byte) (codec.DecodeResult, error) {
	if s.concreteCodec != nil {
		return s.concreteCodec.Decode(in)
	}
	return s.codec.Decode(in)
}

func (s *Conn) ReadAndDispatch(h handler.Handler, scratch []byte, budgetBytes, maxPackets int, edge bool) (bool, error) {
	if budgetBytes <= 0 {
		budgetBytes = len(scratch)
	}
	if maxPackets <= 0 {
		maxPackets = 64
	}
	readBytes, packets := 0, 0
	for {
		// Phase 1: drain buffered leftover from the inbound buffer.
		for packets < maxPackets {
			res, err := s.decodeFast(s.inbound.Bytes())
			if err != nil {
				return false, err
			}
			if !res.Ready {
				break
			}
			h.OnPacket(s.handle, res.Packet)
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
			res, err := s.decodeFast(s.inbound.Bytes())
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
			readBytes += n
			s.touchRead()
			// Zero-copy fast path: when the inbound buffer is empty (no
			// partial frame from a prior read), decode directly from the
			// scratch buffer; only leftover bytes are copied to inbound.
			if len(s.inbound.Bytes()) == 0 {
				data := scratch[:n]
				for packets < maxPackets {
					res, decErr := s.decodeFast(data)
					if decErr != nil {
						return false, decErr
					}
					if !res.Ready {
						break
					}
					h.OnPacket(s.handle, res.Packet)
					data = data[res.Consumed:]
					packets++
					if s.closeRequested.Load() || s.closed.Load() {
						return false, nil
					}
					if len(data) == 0 {
						break
					}
				}
				if len(data) > 0 {
					s.inbound.Append(data)
				}
			} else {
				// Frame-spanning: inbound has a partial frame head; append
				// the new data so a complete frame can be decoded next
				// iteration.
				s.inbound.Append(scratch[:n])
			}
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
