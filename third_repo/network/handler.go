package network

import (
	"errors"
	"sync/atomic"
	"time"

	gnet "github.com/panjf2000/gnet/v2"
)

// Handler 是业务层提供的事件处理器——一个 struct 携带三个 func 回调。
// 比 interface 更轻（无 itab），比"Callbacks"更达意（Go 惯例：http.Handler、
// gnet.EventHandler 都叫 Handler）。用户直接填 struct，不需实现接口
type Handler struct {
	// OnPacket 是收到完整帧后的回调（muduo MessageCallback），在所属事件
	// 循环 goroutine 上调用。必需——nil 会在首包 panic（调用方 bug）
	OnPacket func(*Conn, []byte)
	// OnOpen 在连接建立后调用一次。可选，nil = no-op
	OnOpen func(*Conn)
	// OnClose 在连接关闭后调用一次。可选，nil = no-op
	OnClose func(*Conn, error)
}

// handlerCore 是 Server 与 Client 共享的 gnet.EventHandler 实现。
// 把 gnet 的连接生命周期事件翻译为对 Handler 回调的调用
type handlerCore struct {
	gnet.BuiltinEventEngine
	codec   Codec
	handler Handler
	nextID  atomic.Uint64

	eng          gnet.Engine
	engReady     chan struct{} // Server 用（OnTick 后 close）；Client 为 nil
	engPublished bool
}

func (h *handlerCore) OnBoot(eng gnet.Engine) gnet.Action {
	h.eng = eng
	return gnet.None
}

// OnTick 在 activateReactors（所有事件循环注册完成）之后才触发。
// go 语句的 happens-before 保证：此处的 eng 状态已包含注册结果。
// 首次 OnTick 发布 eng（close engReady），供 Shutdown/Count 安全使用
func (h *handlerCore) OnTick() (time.Duration, gnet.Action) {
	if !h.engPublished {
		h.engPublished = true
		if h.engReady != nil {
			close(h.engReady)
		}
	}
	return time.Hour, gnet.None
}

func (h *handlerCore) OnOpen(c gnet.Conn) ([]byte, gnet.Action) {
	sig, isDial := c.Context().(*dialSignal)

	conn := newConn(h.nextID.Add(1), c, h.codec)
	c.SetContext(conn)

	if h.handler.OnOpen != nil {
		h.handler.OnOpen(conn)
	}

	if isDial {
		if conn.closed.Load() {
			sig.result <- dialResult{err: ErrClosed}
		} else {
			sig.result <- dialResult{conn: conn}
		}
	}
	return nil, gnet.None
}

func (h *handlerCore) OnTraffic(c gnet.Conn) gnet.Action {
	conn, ok := c.Context().(*Conn)
	if !ok {
		return gnet.Close
	}
	buf, _ := c.Next(c.InboundBuffered())
	for len(buf) > 0 {
		payload, consumed, err := conn.codec.Decode(buf)
		if errors.Is(err, ErrNeedMore) {
			break
		}
		if err != nil {
			return gnet.Close
		}
		h.handler.OnPacket(conn, payload)
		buf = buf[consumed:]
	}
	return gnet.None
}

func (h *handlerCore) OnClose(c gnet.Conn, err error) gnet.Action {
	if conn, ok := c.Context().(*Conn); ok && h.handler.OnClose != nil {
		h.handler.OnClose(conn, err)
	}
	return gnet.None
}
