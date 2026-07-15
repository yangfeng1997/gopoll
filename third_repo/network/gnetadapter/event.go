//go:build linux && amd64

package gnetadapter

import (
	"time"

	"github.com/panjf2000/gnet/v2"

	"gopoll/third_repo/network"
)

// eventHandler 是 Server 与 Client 共用的 gnet.EventHandler 实现：把 gnet
// 的连接生命周期事件翻译为对 network.Delegate/network.Handler 的调用，
// 业务与核心从不感知 gnet.Conn/gnet.Action 的存在。
//
// 嵌入 gnet.BuiltinEventEngine 以获得 OnShutdown 等未覆写方法的空实现。
type eventHandler struct {
	gnet.BuiltinEventEngine

	delegate network.Delegate
	tick     time.Duration

	// engineReady 供 serverAdapter.Serve 同步等待、取得 Engine 用于后续
	// Shutdown/Count。缓冲为 1，client 场景（永远为 nil）不涉及。
	//
	// 注意：Engine 不能在 OnBoot 里直接投递——gnet 内部先触发 OnBoot，
	// 随后才在同一 goroutine 里执行 activateReactors 把事件循环注册进
	// Engine（写 eng.eventLoops）；若 OnBoot 把 Engine 转手给另一个
	// goroutine并立即调用 CountConnections()/Stop()，会与这次注册写入
	// 发生真实的数据竞争（gnet 自身也没有为此提供同步原语）。
	//
	// 解决办法：改为在首次 OnTick 触发时才投递 Engine。activateReactors
	// 先完成全部事件循环注册，再以 go 语句分别启动各事件循环与 ticker
	// goroutine；按 Go 内存模型，go 语句建立“此前所有写入 happens-before
	// 新 goroutine 内的读取”的边界，因此 ticker goroutine 里读到的 Engine
	// 状态必然已包含注册结果。forceTicker（见 options.go）确保即使业务
	// 未启用 Tick，我们也强制打开 gnet 的 ticker 以获得这一同步点。
	engineReady chan gnet.Engine

	// engine 是 OnBoot 时缓存的 Engine，仅在 run-goroutine 内写入、
	// 之后在由同一 goroutine 派生的 ticker goroutine 内读取一次
	// （见上，go 语句保证了这里不需要额外同步）。
	engine gnet.Engine
	// tickerFired 标记 engineReady 是否已投递，OnTick 只在单个 ticker
	// goroutine 内串行调用，无需原子操作。
	tickerFired bool

	// onDial 是可选的握手回调，仅 clientAdapter.Dial 使用：当且仅当
	// gnet.Conn 的初始 Context 是一个 *dialSignal 时，OnOpen 会在建连
	// 完成/失败后把结果投递给它，而不是把 sig 当成永久 binding 使用。
	// Server 侧连接的初始 Context 恒为 nil，因此该分支对 Server 不生效。
}

// OnBoot 在引擎准备好接受连接时触发（服务端监听就绪 / 客户端事件循环启动），
// 缓存 gnet.Engine；真正对外投递延迟到首次 OnTick（见上方字段注释）。
func (h *eventHandler) OnBoot(eng gnet.Engine) gnet.Action {
	h.engine = eng
	return gnet.None
}

// dialSignal 是 clientAdapter.Dial 用来在“发起拨号”与“OnOpen 回调”两个
// goroutine 之间传递握手结果的一次性通道，见 client.go。
type dialSignal struct {
	result chan dialResult
}

type dialResult struct {
	conn network.Conn
	err  error
}

// OnOpen 在新连接建立（服务端 accept 或客户端 dial/enroll 成功）时触发。
func (h *eventHandler) OnOpen(c gnet.Conn) ([]byte, gnet.Action) {
	// clientAdapter.Dial 会把 *dialSignal 作为初始 Context 传入
	// （见 client.go 的 DialContext 调用），OnOpen 是消费它的唯一入口。
	sig, isDial := c.Context().(*dialSignal)

	io := newConnIO(c)
	conn := h.delegate.NewConn(io)
	c.SetContext(&binding{conn: conn, io: io})

	openErr := h.delegate.Handler().OnOpen(conn)

	if isDial {
		if openErr != nil {
			sig.result <- dialResult{err: openErr}
		} else {
			sig.result <- dialResult{conn: conn}
		}
	}

	if openErr != nil {
		return nil, gnet.Close
	}
	return nil, gnet.None
}

// OnTraffic 在本地 socket 收到远端数据时触发，驱动共享的 network.Dispatch
// 解码循环；解码出错（含超帧）时关闭连接，OnClose 会随后触发。
func (h *eventHandler) OnTraffic(c gnet.Conn) gnet.Action {
	b, ok := c.Context().(*binding)
	if !ok {
		// 理论上不会发生：OnOpen 总是先于 OnTraffic 设置 binding。
		return gnet.Close
	}

	err := network.Dispatch(b.io, h.delegate.Codec(), h.delegate.Handler(), b.conn)
	if err != nil {
		return gnet.Close
	}
	return gnet.None
}

// OnClose 在连接关闭后触发，把 gnet 的关闭原因转交给业务 Handler.OnClose。
func (h *eventHandler) OnClose(c gnet.Conn, err error) gnet.Action {
	b, ok := c.Context().(*binding)
	if !ok {
		return gnet.None
	}
	h.delegate.Handler().OnClose(b.conn, err)
	return gnet.None
}

// syncTickInterval 是 serverAdapter 借用 gnet ticker 投递 Engine（见
// engineReady 注释）时使用的轮询间隔，仅在业务未配置 Tick 时生效。
const syncTickInterval = 200 * time.Millisecond

// OnTick 首次触发时把 OnBoot 缓存的 Engine 投递给 engineReady（仅
// serverAdapter 设置了该 channel；client 场景为 nil，跳过）；随后（若
// h.tick > 0）周期性调用业务 Handler 的可选 Ticker.OnTick。
func (h *eventHandler) OnTick() (time.Duration, gnet.Action) {
	if !h.tickerFired {
		h.tickerFired = true
		if h.engineReady != nil {
			h.engineReady <- h.engine
		}
	}
	if h.tick <= 0 {
		return syncTickInterval, gnet.None
	}
	if t, ok := h.delegate.Handler().(network.Ticker); ok {
		if err := t.OnTick(); err != nil {
			return h.tick, gnet.Shutdown
		}
	}
	return h.tick, gnet.None
}
