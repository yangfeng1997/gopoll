//go:build linux && amd64

// Package gnetmesh 是基于 gnet 的 session + SessionMgr 最小骨架，演示
// "gnet loop 负责 I/O、主线程 SessionMgr 负责业务与回包" 的链路：
//
//   - OnOpen 建 Session（持有 gnet.Conn），SetContext 挂到 conn，投 register 到主线程
//   - OnTraffic 拷贝入站字节（gnet inbound buffer 会被复用，必须拷贝），投 packet 到主线程
//   - OnClose 投 unregister 到主线程
//   - SessionMgr.Run 单线程 owns sessions map：消费 channel、处理包、调
//     session.conn.AsyncWrite 回包（cb 归还 buf——gnet AsyncWrite 不拷贝 buf，
//     调用方须保活到 cb）
//
// 主线程（SessionMgr goroutine）off-loop 写走 AsyncWrite（并发安全、提交到 owning
// loop）；handler 内若能就地算响应，用 c.Write（in-loop 直写、更快）
package gnetmesh

import (
	"sync"
	"sync/atomic"

	gnet "github.com/panjf2000/gnet/v2"
)

// Session 是一条连接的业务态。由 OnOpen（loop goroutine）创建，持有 gnet.Conn
// 供主线程 AsyncWrite 回包。Session 自身无锁——只在 SessionMgr goroutine 读写
type Session struct {
	id   uint64
	conn gnet.Conn
}

// req 是 loop→主线程 的投递。kind 区分 register/unregister/packet
type req struct {
	kind  int
	sess  *Session
	id    uint64
	frame []byte // packet 才用：拷贝出来的入站字节
}

const (
	kindRegister = iota
	kindUnregister
	kindPacket
)

// SessionMgr 是主线程实体：单 goroutine 拥有 sessions map 与所有 Session 状态。
// gnet loop（多 loop）只通过 incoming channel 投递，不碰 map，故无锁
type SessionMgr struct {
	incoming chan req
	stop     chan struct{}
	done     chan struct{}
	sessions map[uint64]*Session
	nextID   uint64
	// handlePacket 是业务回调（主线程调用）。骨架里 echo：直接回写 frame。
	// 真实场景替换为业务逻辑（查表、转发等）
	handlePacket func(sess *Session, frame []byte)
}

// NewSessionMgr 创建一个 SessionMgr。handlePacket 在主线程被调，可安全调
// sess.conn.AsyncWrite 回包
func NewSessionMgr(handlePacket func(sess *Session, frame []byte)) *SessionMgr {
	return &SessionMgr{
		incoming:     make(chan req, 4096),
		stop:         make(chan struct{}),
		done:         make(chan struct{}),
		sessions:     make(map[uint64]*Session),
		handlePacket: handlePacket,
	}
}

// Run 在独立 goroutine 跑，消费 incoming 直到 Stop。所有 sessions map 变更
// 与 handlePacket 调用都在此 goroutine——单线程，无需任何锁
func (m *SessionMgr) Run() {
	defer close(m.done)
	for {
		select {
		case <-m.stop:
			return
		case r := <-m.incoming:
			switch r.kind {
			case kindRegister:
				m.sessions[r.sess.id] = r.sess
			case kindUnregister:
				delete(m.sessions, r.id)
			case kindPacket:
				m.handlePacket(r.sess, r.frame)
			}
		}
	}
}

// Stop 通知 Run 退出并等待
func (m *SessionMgr) Stop() {
	close(m.stop)
	<-m.done
}

// enqueue 由 gnet loop 调用（非阻塞投递，loop 不被阻塞）
func (m *SessionMgr) enqueue(r req) {
	m.incoming <- r
}

func (m *SessionMgr) allocID() uint64 { return atomic.AddUint64(&m.nextID, 1) }

// --- gnet EventHandler ---

// Mesh 实现 gnet.EventHandler，桥接 gnet loop 与 SessionMgr
type Mesh struct {
	gnet.BuiltinEventEngine
	mgr *SessionMgr
}

// NewMesh 构造一个 gnet server 骨架。gnet.Run(mesh, addr, opts...) 启动
func NewMesh(mgr *SessionMgr) *Mesh { return &Mesh{mgr: mgr} }

func (m *Mesh) OnOpen(c gnet.Conn) (out []byte, action gnet.Action) {
	sess := &Session{id: m.mgr.allocID(), conn: c}
	c.SetContext(sess) // in-loop，安全；OnTraffic 用 Context() 取回
	m.mgr.enqueue(req{kind: kindRegister, sess: sess})
	return
}

func (m *Mesh) OnTraffic(c gnet.Conn) (action gnet.Action) {
	sess, _ := c.Context().(*Session)
	// 读全部入站字节。gnet 的 inbound buffer 在 OnTraffic 返回后可能被复用，
	// 跨 goroutine 投递必须拷贝
	n := c.InboundBuffered()
	if n == 0 {
		return
	}
	buf, _ := c.Next(n)
	frame := make([]byte, n)
	copy(frame, buf)
	m.mgr.enqueue(req{kind: kindPacket, sess: sess, frame: frame})
	return
}

func (m *Mesh) OnClose(c gnet.Conn, err error) (action gnet.Action) {
	if sess, _ := c.Context().(*Session); sess != nil {
		m.mgr.enqueue(req{kind: kindUnregister, id: sess.id})
	}
	return
}

// --- echo 业务回调示例 ---

// EchoHandler 返回一个 handlePacket：echo 回写 frame。演示 AsyncWrite +
// buf 保活到 cb 的正确模式。frame 是 OnTraffic 拷贝的，cb 里释放即可
func EchoHandler() func(sess *Session, frame []byte) {
	return func(sess *Session, frame []byte) {
		// AsyncWrite 不拷贝 frame——它把 frame 指针提交到 owning loop，loop
		// 排空时才写。故 frame 须保活到 cb；这里 frame 本就是 OnTraffic 拷贝
		// 出来的独立 buffer，cb 里不再需要即可（GC 回收，无需显式放池）
		_ = sess.conn.AsyncWrite(frame, func(gnet.Conn, error) error {
			// frame 在此之后不再被引用，可安全丢弃（GC 接管）
			// 真实场景若用 pool：frame 池化时这里 pool.Put(frame)
			return nil
		})
	}
}

// 用 sync.Pool 的版本（演示 pool + cb 归还模式，真实响应常这样）
var echoPool = sync.Pool{New: func() any { b := make([]byte, 0, 256); return &b }}

// EchoHandlerPooled 同 EchoHandler 但用 pool 复用响应 buffer
func EchoHandlerPooled() func(sess *Session, frame []byte) {
	return func(sess *Session, frame []byte) {
		bp := echoPool.Get().(*[]byte)
		*bp = append((*bp)[:0], frame...)
		_ = sess.conn.AsyncWrite(*bp, func(gnet.Conn, error) error {
			echoPool.Put(bp)
			return nil
		})
	}
}
