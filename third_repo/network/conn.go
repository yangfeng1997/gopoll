package network

import (
	"net"
	"sync/atomic"

	gnet "github.com/panjf2000/gnet/v2"
)

// Conn 是业务层持有的每连接句柄。具体类型（非 interface）——直接持 gnet.Conn，
// 无 ConnIO/session/Delegate 间接层。loop goroutine 专有 scratch 缓冲，零分配编码。
//
// 并发契约：
//   - WriteDirect/ID/RemoteAddr：仅所属 loop goroutine 调用（in-loop 契约）
//   - Send/Close：任意 goroutine 安全（off-loop）
//   - Context/SetContext：任意 goroutine 安全（atomic）
type Conn struct {
	id      uint64
	gc      gnet.Conn     // 直接持 gnet.Conn，无 ConnIO 间接
	codec   Codec
	scratch []byte        // per-conn 编码缓冲，loop 专有，零分配
	closed  atomic.Bool

	ctx atomic.Pointer[any]

	// addr 在 OnOpen（合法窗口）时缓存，之后任意 goroutine 可安全读
	remoteAddr net.Addr
	localAddr  net.Addr
}

func newConn(id uint64, gc gnet.Conn, codec Codec) *Conn {
	return &Conn{
		id:         id,
		gc:         gc,
		codec:      codec,
		remoteAddr: gc.RemoteAddr(),
		localAddr:  gc.LocalAddr(),
	}
}

func (c *Conn) ID() uint64           { return c.id }
func (c *Conn) RemoteAddr() net.Addr { return c.remoteAddr }
func (c *Conn) LocalAddr() net.Addr  { return c.localAddr }
func (c *Conn) Pending() int          { return c.gc.OutboundBuffered() }

func (c *Conn) Context() any {
	if p := c.ctx.Load(); p != nil {
		return *p
	}
	return nil
}

func (c *Conn) SetContext(v any) {
	c.ctx.Store(&v)
}

// ContextOf 是 Context() 的泛型类型安全包装。Go 接口不能声明泛型方法，
// 故 Conn 是具体类型，ContextOf 以自由函数提供编译期类型检查。
// 调用：sess := network.ContextOf[*Session](conn)。内联，零额外开销
func ContextOf[T any](c *Conn) T {
	v := c.Context()
	if v == nil {
		var z T
		return z
	}
	return v.(T)
}

// WriteDirect 是 in-loop 契约直写：codec.Encode 写入 per-conn scratch（append，
// 零分配），单次 gnet c.Write（1 syscall）。不分配、不 marshal、不走 AsyncWrite。
//
// ⚠ 仅在所属 loop goroutine 的 OnPacket 回调内调用。
// off-loop（广播/主线程）用 Send。误调会竞争 gnet.Conn 的非并发安全 Writer
func (c *Conn) WriteDirect(payload []byte) error {
	c.scratch = c.scratch[:0]
	if err := c.codec.Encode(&c.scratch, payload); err != nil {
		return err
	}
	_, err := c.gc.Write(c.scratch)
	return err
}

// Send 是 off-loop 安全写：per-call buf + gnet c.AsyncWrite（提交回所属 loop）。
// 可从任意 goroutine 调用（广播/主线程 SessionMgr）。buf 在 AsyncWrite 后由
// gnet drain 时消费（gnet 内部拷贝），调用方无需保活
func (c *Conn) Send(payload []byte) error {
	if c.closed.Load() {
		return ErrClosed
	}
	buf := make([]byte, 0, len(payload)+lengthFieldSize)
	if err := c.codec.Encode(&buf, payload); err != nil {
		return err
	}
	return c.gc.AsyncWrite(buf, nil)
}

// Close 关闭连接。幂等，可从任意 goroutine 调用
func (c *Conn) Close() error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	return c.gc.Close()
}
