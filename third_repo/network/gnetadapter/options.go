//go:build linux && amd64

package gnetadapter

import (
	"time"

	"github.com/panjf2000/gnet/v2"
)

// Options 是 gnetadapter 策展过的 gnet 配置子集，只暴露对本库场景有意义的
// 项；不直接 embed gnet.Options，避免把 gnet 的全部选择面（含很少用到的
// UDP 组播/BindToDevice 等）泄漏给业务。零值即合理默认。
type Options struct {
	// NumEventLoop 事件循环数量，<=0 时使用 gnet 默认策略（单核）。
	NumEventLoop int
	// Multicore 为 true 且 NumEventLoop<=0 时，事件循环数取 GOMAXPROCS。
	Multicore bool
	// EdgeTriggeredIO 启用边缘触发 epoll。除非明确了解影响，否则不要开启。
	EdgeTriggeredIO bool
	// ReadBufferCap/WriteBufferCap 单连接读/写缓冲上限（字节），<=0 用 gnet 默认（64KiB）。
	ReadBufferCap  int
	WriteBufferCap int
	// TCPNoDelay 为 false 时关闭 TCP_NODELAY（即允许 Nagle 合并小包）；默认 true（开启 NODELAY）。
	TCPNoDelay bool
	// TCPKeepAlive 大于 0 时启用 TCP keep-alive。
	TCPKeepAlive time.Duration
	// LockOSThread 为 true 时每个事件循环绑定一个 OS 线程。
	LockOSThread bool
	// ReuseAddr/ReusePort 对应 SO_REUSEADDR/SO_REUSEPORT，仅服务端有效。
	ReuseAddr bool
	ReusePort bool
}

// toGnetOptions 把 Options 映射为一组 gnet.Option。enableTicker 控制是否
// 开启 gnet 的 Ticker：serverAdapter 无论业务是否配置 Tick 都会传入 true
// ——这是借用 gnet 的 ticker goroutine 在“事件循环注册完成之后”才启动
// 这一事实，安全地把 OnBoot 期间拿到的 Engine 转交出去（见 event.go 的
// engineReady 注释），而不是本身要驱动业务 Ticker。
func (o Options) toGnetOptions(enableTicker bool) []gnet.Option {
	tcpNoDelay := gnet.TCPNoDelay
	if !o.TCPNoDelay {
		tcpNoDelay = gnet.TCPDelay
	}
	opts := []gnet.Option{
		gnet.WithNumEventLoop(o.NumEventLoop),
		gnet.WithMulticore(o.Multicore),
		gnet.WithEdgeTriggeredIO(o.EdgeTriggeredIO),
		gnet.WithReadBufferCap(o.ReadBufferCap),
		gnet.WithWriteBufferCap(o.WriteBufferCap),
		gnet.WithTCPNoDelay(tcpNoDelay),
		gnet.WithTCPKeepAlive(o.TCPKeepAlive),
		gnet.WithLockOSThread(o.LockOSThread),
		gnet.WithReuseAddr(o.ReuseAddr),
		gnet.WithReusePort(o.ReusePort),
		gnet.WithTicker(enableTicker),
	}
	return opts
}
