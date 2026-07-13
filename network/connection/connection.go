//go:build linux && amd64

package connection

import (
	"gopoll/network/timer"
	"errors"
	"gopoll/network/backpressure"
	"gopoll/network/buffer"
	"gopoll/network/codec"
	neterr "gopoll/network/errors"
	"gopoll/network/option"
	"gopoll/network/packet"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

// ID 是连接的唯一标识符
type ID uint64

// Generation 是连接的代数，防重放
type Generation uint64

// Role 描述连接是被接受的还是主动拨出的
type Role uint8

const (
	RoleAccepted Role = iota + 1
	RoleDialed
)

// Connection 是应用层持有的每连接句柄，可向对端回写或关闭连接
// 具体实现将变更路由至所属 EventLoop，可从任意 goroutine 安全调用
type Connection interface {
	ID() ID
	Generation() Generation
	Role() Role
	PendingBytes() int
	WritePacket(cmd packet.CmdID, payload []byte) error
	WriteDirect(cmd packet.CmdID, payload []byte) error
	Close() error
	DrainClose(timeout time.Duration) error
}

// Callbacks 由所属的 EventLoop 在建连时注入，是 Conn 与其 owning loop 之间的
// 依赖倒置接缝：所有需要回到所属 loop 执行的操作都走这里，避免 connection
// 包反向 import eventloop。Conn 仅在 owner 路径中调用这些回调
type Callbacks struct {
	// SubmitConnTask 将一条连接命令提交到所属 loop；loop 在执行 task 前
	// 校验 id+generation（防 stale，fd 复用安全）。用于 off-loop 的
	// WritePacket/Close/DrainClose
	SubmitConnTask func(id ID, generation Generation, task func(*Conn)) error
	EnableWrite    func(*Conn) error
	DisableWrite   func(*Conn) error
	ResumeRead     func(*Conn) error
	PauseRead      func(*Conn) error
	// OnPendingDelta 报告此连接的待发送字节变化，以便所属 loop 维护其聚合负载
	// 计数器，用于负载感知调度。可为 nil
	OnPendingDelta func(int64)
	// ScheduleTimer 在所属 loop 的 TimingWheel 上设置一次性定时器，并
	// 返回可取消的入口。未配置连接定时器时可为 nil
	ScheduleTimer func(*Conn, uint64, timer.Callback) *timer.Entry
	Close         func(*Conn, error) error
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
	id         ID
	generation Generation
	role       Role
	handler    EventHandler
	codec      codec.Codec
	// concreteCodec 是 codec 为 *LengthFieldCodec（默认）时的类型化快捷方式。
	// 热路径 Decode/EncodeTo 调用使用此具体方法——无接口分发——对自定义
	// （非长度字段）codec 回退到 codec.Codec 接口
	concreteCodec *codec.LengthFieldCodec
	inbound       buffer.InboundBuffer
	outbound      buffer.OutboundBuffer
	watermark     backpressure.Watermark
	lowWater      int
	loop          Callbacks

	closed         atomic.Bool
	closeRequested atomic.Bool
	drainRequested atomic.Bool
	pendingBytes   atomic.Int64
	writeArmed     bool
	readPaused     bool

	// scratch 是每个连接的可复用编码缓冲区。所属 loop 通过 EncodeInto 将帧
	// 编码到其中，然后用 writeNonblocking 写入。它增长一次并被复用，
	// 因此稳态编码路径为零分配
	scratch []byte

	// 定时器状态（owner 专有）。tick 值以 TimingWheel 的 tick 为单位；所属
	// loop 通过 nowTick 提供当前 tick
	nowTick        func() uint64
	lastReadTick   uint64
	lastWriteTick  uint64
	idleTimeout    uint64
	heartbeatEvery uint64
	writeTimeout   uint64
	idleTimer      *timer.Entry
	heartbeatTimer *timer.Entry
	writeTimer     *timer.Entry
}

// New 是 Conn 的内部工厂，由所属 EventLoop 在建连时调用并注入 Callbacks
// 与该连接的业务 handler；handler 随连接一同存储（muduo/netty 模型），
// eventloop 不再维护 per-fd handler 表
func New(fd int, id ID, gen Generation, role Role, handler EventHandler, cb Callbacks, c codec.Codec, opt option.NetworkOption) *Conn {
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
		fd:             fd,
		id:             id,
		generation:     gen,
		role:           role,
		handler:        handler,
		codec:          c,
		concreteCodec:  concreteCodecFor(c),
		inbound:        buffer.NewInbound(opt.Buffer.ReadBufferSize),
		outbound:       buffer.NewOutbound(opt.Buffer.WriteBufferSize),
		watermark:      backpressure.NewWatermark(opt.Backpressure.ConnHighWatermark, opt.Backpressure.ConnHardLimit),
		lowWater:       opt.Backpressure.ConnLowWatermark,
		loop:           cb,
		idleTimeout:    durToTicks(opt.Connection.IdleTimeout),
		heartbeatEvery: durToTicks(opt.Connection.HeartbeatInterval),
		writeTimeout:   durToTicks(opt.Connection.WriteTimeout),
	}
	return s
}

func (s *Conn) FD() int                { return s.fd }
func (s *Conn) ID() ID                 { return s.id }
func (s *Conn) Generation() Generation { return s.generation }
func (s *Conn) Role() Role             { return s.role }
func (s *Conn) Handler() EventHandler  { return s.handler }
func (s *Conn) IsClosed() bool         { return s.closed.Load() }
func (s *Conn) PendingBytes() int      { return int(s.pendingBytes.Load()) }
func (s *Conn) WriteArmed() bool       { return s.writeArmed }

// Connection 接口实现：跨 goroutine 安全的写入和关闭，通过 submitConn 路由到所属 EventLoop。

func (s *Conn) WritePacket(cmd packet.CmdID, payload []byte) error {
	owned := append([]byte(nil), payload...)
	return s.loop.SubmitConnTask(s.id, s.generation, func(owner *Conn) {
		if err := owner.WritePacketDirect(cmd, owned); err != nil && owner.loop.Close != nil {
			_ = owner.loop.Close(owner, err)
		}
	})
}

// WriteDirect 在 OnPacket 分派期间内联写入：若调用方就是当前正分派的连接
// （经进程级 activeConn 判定），直接 WritePacketDirect，零提交零拷贝；
// 否则（在 loop 上但写的是别的连接）回退 WritePacket 异步提交。
//
// ⚠ 仅 in-loop：activeConn 是进程级 atomic.Pointer，由所属 loop 在
// OnPacket 分派前后 Set/Clear。WriteDirect 必须从所属 loop 的 OnPacket
// handler 调用；off-loop 写请用 WritePacket（异步、拷贝、线程安全）。
// 经实测，全局 atomic.Load（x86 单条 MOV、地址固定、L1 常驻）比 per-loop
// 指针的依赖性双解引用更快且方差更小，故 activeConn 保持进程级
func (s *Conn) WriteDirect(cmd packet.CmdID, payload []byte) error {
	if owner := activeConn.Load(); owner != nil &&
		owner.ID() == s.id &&
		owner.Generation() == s.generation {
		return owner.WritePacketDirect(cmd, payload)
	}
	return s.WritePacket(cmd, payload)
}

func (s *Conn) Close() error {
	return s.loop.SubmitConnTask(s.id, s.generation, func(owner *Conn) {
		if owner.closeRequested.CompareAndSwap(false, true) && owner.loop.Close != nil {
			_ = owner.loop.Close(owner, nil)
		}
	})
}

func (s *Conn) DrainClose(_ time.Duration) error {
	return s.loop.SubmitConnTask(s.id, s.generation, func(owner *Conn) {
		if !owner.closeRequested.CompareAndSwap(false, true) {
			return
		}
		owner.drainRequested.Store(true)
		if owner.loop.Close != nil {
			_ = owner.loop.Close(owner, nil)
		}
	})
}

func (s *Conn) CloseDirect() bool {
	if !s.closed.CompareAndSwap(false, true) {
		return false
	}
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

func (s *Conn) ReadAndDispatch(scratch []byte, budgetBytes, maxPackets int, edge bool) (bool, error) {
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
			s.handler.OnPacket(s, res.Packet)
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
					s.handler.OnPacket(s, res.Packet)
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
