package network

import (
	"net"
	"sync"
	"sync/atomic"
)

// bufWriterPool 复用 off-loop Send 与 in-loop WriteDirect 的帧拼接缓冲。
// gnet c.Write 会拷贝数据（inline 发送或入 outbound 块），返回后 buf 不再
// 被引用，可安全归还池
var bufWriterPool = sync.Pool{New: func() any { return &bufWriter{} }}

// session 是 Conn 的核心实现，由 server/client 在 Delegate.NewConn 中构造。
// 它把业务可见的 Conn 语义（跨 goroutine 安全的 Send/Close/Context）叠加在
// adapter 提供的 ConnIO 之上，不感知具体后端。
type session struct {
	id      uint64
	io      ConnIO
	codec   Codec
	handler Handler

	ctx    atomic.Pointer[any]
	closed atomic.Bool
}

// newSession 构造一个 session，id 由调用方（server/client）保证唯一。
func newSession(id uint64, io ConnIO, codec Codec, handler Handler) *session {
	return &session{id: id, io: io, codec: codec, handler: handler}
}

var _ Conn = (*session)(nil)

func (s *session) ID() uint64 { return s.id }

func (s *session) RemoteAddr() net.Addr { return s.io.RemoteAddr() }

func (s *session) LocalAddr() net.Addr { return s.io.LocalAddr() }

func (s *session) Context() any {
	if p := s.ctx.Load(); p != nil {
		return *p
	}
	return nil
}

func (s *session) SetContext(ctx any) {
	s.ctx.Store(&ctx)
}

func (s *session) Pending() int { return s.io.Pending() }

// Send 将 payload 编码为一帧后，通过 ConnIO.AsyncWrite 提交回连接所属的
// 事件循环写出。
//
// 之所以不区分"调用方是否恰好就在所属循环 goroutine 上"并对此走同步直写
// 快路径：那个判断只能反映"最近一次 OnOpen/Dispatch 是否仍在同一连接上
// 执行"，无法反映"当前 Send 的调用方是不是那个正在执行回调的 goroutine
// 本身"——例如某个 worker goroutine 正在向大量在线连接广播时，其中一条连接
// 恰好同时收到对端数据、事件循环线程正在其 OnPacket 回调内，这在真实游戏
// 服务器场景下是常态而非小概率边界：两个不同 goroutine 会同时判定"on
// loop"，进而都尝试直接调用非并发安全的 ConnIO.Write/Flush，造成数据交错
// 损坏。因此这里统一走安全的 AsyncWrite 提交路径，用一次编码+提交的开销
// 换取任何调用场景下都正确。
func (s *session) Send(payload []byte) error {
	if s.closed.Load() {
		return ErrClosed
	}
	buf := &bufWriter{}
	if err := s.codec.Encode(buf, payload); err != nil {
		return err
	}
	return s.io.AsyncWrite(buf.buf)
}

// WriteDirect 实现 in-loop 契约直写：codec.Encode 写入池化 buf 后，用一次
// ConnIO.Write（gnet c.Write，in-loop 非并发安全）写出，跳过 AsyncWrite 自
// 提交（eventfd+队列+下一轮排空）。仅在 OnPacket/OnTick 等 in-loop 回调内
// 调用，off-loop 用 Send。单次 c.Write 对齐 gnet 原生（1 syscall/帧）
func (s *session) WriteDirect(payload []byte) error {
	if s.closed.Load() {
		return ErrClosed
	}
	w := bufWriterPool.Get().(*bufWriter)
	w.buf = w.buf[:0]
	err := s.codec.Encode(w, payload)
	if err == nil {
		_, err = s.io.Write(w.buf)
	}
	bufWriterPool.Put(w)
	return err
}

func (s *session) Close() error {
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	return s.io.Close()
}

// bufWriter 是一个仅用于 off-loop Send 路径的最小 Writer 实现：把
// Codec.Encode 写出的字节聚合成一段独占缓冲，再整体交给 ConnIO.AsyncWrite。
// Flush 是 no-op——AsyncWrite 本身即代表"发送"。
type bufWriter struct{ buf []byte }

func (w *bufWriter) Write(p []byte) (int, error) {
	w.buf = append(w.buf, p...)
	return len(p), nil
}

func (w *bufWriter) Flush() error { return nil }
