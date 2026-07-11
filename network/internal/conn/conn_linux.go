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

// Callbacks 由所属的 EventLoop 安装。Conn 仅在 owner 路径中调用这些回调，
// 但 Submit 是外部网关除外
type Callbacks struct {
	Submit       func(func()) error
	EnableWrite  func(*Conn) error
	DisableWrite func(*Conn) error
	ResumeRead   func(*Conn) error
	PauseRead  func(*Conn) error
	// OnPendingDelta 报告此连接的待发送字节变化，以便所属 loop 维护其聚合负载
	// 计数器，用于负载感知调度。可为 nil
	OnPendingDelta func(int64)
	// ScheduleTimer 在所属 loop 的 TimingWheel 上设置一次性定时器，并
	// 返回可取消的入口。未配置连接定时器时可为 nil
	ScheduleTimer func(*Conn, uint64, timer.Callback) *timer.Entry
	Close        func(*Conn, error) error
}

// Handle 是传递给应用层处理器的值。其物理表示仅包含不可变的身份元数据，
// 用于将命令路由回所属的 EventLoop。它不包含指针、接口、函数、fd、
// codec、buffer、owner handle 或 owner 操作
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

// WriteDirect 当调用方 handler 在所属 loop 上时（activeConn 匹配此 Handle）
// 执行内联写入。从其他上下文调用时回退到异步 WritePacket 路径。
// 内联路径不做 payload 拷贝——handler 必须确保 payload 在 WriteDirect
// 返回前保持有效（通常情况下是满足的，因为 OnPacket 的 PacketView 在
// handler 执行期间一直存活）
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

// DrainClose 请求优雅关闭：停止读取、刷新待发送数据，然后关闭。
// 它像 Close 一样通过所属 loop 路由；所属 loop 的关闭路径观察到 drain
// 标志后在释放资源前执行刷新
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

// DrainRequested 报告所属 loop 是否应在关闭前刷新待发送数据
func (s *Conn) DrainRequested() bool { return s.drainRequested.Load() }

// concreteCodecFor 如果 c 是默认 codec 则返回类型化的 *LengthFieldCodec，
// 否则返回 nil，使热路径调用方回退到 Codec 接口
func concreteCodecFor(c codec.Codec) *codec.LengthFieldCodec {
	if lfc, ok := c.(*codec.LengthFieldCodec); ok {
		return lfc
	}
	return nil
}

// Conn 是完整的 owner 专有连接状态。它永远不会跨越内部包边界，
// 也不会存储在 Handle 中
type Conn struct {
	fd         int
	loopID     uint64
	id         connection.ID
	generation connection.Generation
	role       connection.Role
	codec      codec.Codec
	// concreteCodec 是 codec 为 *LengthFieldCodec（默认）时的类型化快捷方式。
	// 热路径 Decode/EncodeTo 调用使用此具体方法——无接口分发——对自定义
	// （非长度字段）codec 回退到 codec.Codec 接口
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

	// scratch 是每个连接的可复用编码缓冲区。所属 loop 通过 EncodeInto 将帧
	// 编码到其中，然后用 writeNonblocking 写入。它增长一次并被复用，
	// 因此稳态编码路径为零分配
	scratch []byte

	// 定时器状态（owner 专有）。tick 值以 TimingWheel 的 tick 为单位；所属
	// loop 通过 nowTick 提供当前 tick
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

// New 是 Conn 及其 Handle 的内部工厂。Publish 只能在 poller 注册成功后调用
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

// Publish 在 poller 注册后使 PendingBytes 快照对外可见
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

// cancelTimers 取消所有已设置的连接定时器。owner 专有
func (s *Conn) cancelTimers() {
	if s.loop.ScheduleTimer == nil && s.nowTick == nil {
		return
	}
	// 所属 loop 的 wheel.Cancel 可通过 nil 安全路径访问：定时器通过 schedule
	// 回调返回的入口取消。我们通过清除 nowTick 来标记已取消，
	// 这样重调度循环会变为无操作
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

// applyWrite 计入 n 个新缓冲的发送字节：pending 计数器、写 tick 记账，
// 以及超过高水位时连接级别的读暂停。由 appendOutbound（传统拷贝路径）
// 和 WritePacketDirect 中的直接编码到发送缓冲区路径共同使用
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
	// 一旦待发送数据降至低水位以下，恢复读取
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

// ReadPaused 报告是否因发送反压而暂停读取。它是 owner 路径状态
func (s *Conn) ReadPaused() bool { return s.readPaused }

// touchRead 记录最近一次读取活动的 tick，用于空闲超时计算
func (s *Conn) touchRead() {
	if s.nowTick != nil {
		s.lastReadTick = s.nowTick()
	}
}

// touchWrite 记录最近一次写入活动的 tick，用于写超时计算
func (s *Conn) touchWrite() {
	if s.nowTick != nil {
		s.lastWriteTick = s.nowTick()
	}
}

// StartTimers 使用所属 loop 的 TimingWheel 设置空闲/心跳/写定时器。
// 必须在注册后从所属 loop 上调用。loop 提供 nowTick（当前轮 tick）
// 和 schedule（wheel.After）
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
	// 为剩余的空闲窗口重新调度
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
	// 心跳发送一个无操作保活帧，让对端感知流量；然后重新调度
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
		// 无待发送数据；重新调度并等待下一次入队以重置
		if s.loop.ScheduleTimer != nil {
			s.writeTimer = s.loop.ScheduleTimer(s, s.writeTimeout, s.checkWriteTimeout)
		}
		return
	}
	if now-s.lastWriteTick >= s.writeTimeout {
		// 最后一次尝试刷新，然后关闭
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
	// 编码前硬限制检查：在工作之前拒绝，避免需要回滚部分编码的帧
	if s.watermark.Check(s.PendingBytes()+encodedLen) == backpressure.HardLimitExceeded {
		return neterr.ErrClosed
	}
	// 编码到可复用的 scratch 中。EncodeTo 是具体方法调用
	// （无接口装箱）——它增长 scratch 一次，然后复用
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
		// 有先前的待发送数据：此帧排在其后
		s.appendOutbound(encoded)
		return s.ensureWriteInterest()
	}
	// 发送缓冲区为空：直接将 scratch 缓冲区写入 fd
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

// writevNonblocking 在单个 writev(2) 系统调用中写入聚合的切片，
// 批量处理帧大小的块，而不是每个帧发一次 write。与 writeNonblocking
// 类似，它将 EAGAIN 视为零字节（非错误）结果
func writevNonblocking(fd int, slices [][]byte) (int, error) {
	if len(slices) == 0 {
		return 0, nil
	}
	// 丢弃尾部空切片；writev 容忍零长度 iovec，但裁剪可保持数量
	// 在内核限制之内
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
		// 阶段 1：排空入站缓冲区中已缓冲的残留数据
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
			// 零拷贝快速路径：当入站缓冲区为空（之前读取没有残留
			// 不完整帧）时，直接从 scratch 缓冲区解码；
			// 仅将剩余字节拷贝到入站缓冲区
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
				// 跨帧情况：入站缓冲区中有不完整的帧头；
				// 追加新数据，以便下次迭代能解码出完整帧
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
