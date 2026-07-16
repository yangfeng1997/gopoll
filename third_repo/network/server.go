package network

import (
	"context"

	gnet "github.com/panjf2000/gnet/v2"
)

// Server 是业务侧服务端句柄。底层用 gnet.Run（阻塞监听 + 事件循环）。
// 嵌入 handlerCore 获得 gnet.EventHandler 实现
type Server struct {
	*handlerCore
	addr         string
	numEventLoop int
}

// NewServer 构造一个 gnet 后端的 Server。
//   - addr: 监听地址，如 "tcp://127.0.0.1:9999" 或 "unix:///tmp/x.sock"
//   - codec: 帧编解码器（如 NewLengthFieldCodec(0)）
//   - numEventLoop: 事件循环数，0 = gnet 默认（单核）
//   - h: 事件处理器（OnPacket 必需，OnOpen/OnClose 可选 nil = no-op）
func NewServer(addr string, codec Codec, numEventLoop int, h Handler) *Server {
	core := &handlerCore{
		codec:    codec,
		handler:  h,
		engReady: make(chan struct{}),
	}
	return &Server{handlerCore: core, addr: addr, numEventLoop: numEventLoop}
}

// Start 阻塞运行（gnet.Run），直至 ctx 取消或致命错误。调用方通常 go s.Start(ctx)
func (s *Server) Start(ctx context.Context) error {
	gopts := []gnet.Option{gnet.WithTicker(true)}
	if s.numEventLoop > 0 {
		gopts = append(gopts, gnet.WithNumEventLoop(s.numEventLoop))
	}
	return gnet.Run(s, s.addr, gopts...)
}

// Shutdown 优雅关闭：等待 eng 就绪后 Stop
func (s *Server) Shutdown(ctx context.Context) error {
	<-s.engReady
	return s.eng.Stop(ctx)
}

// Count 返回当前活跃连接数
func (s *Server) Count() int {
	select {
	case <-s.engReady:
		return s.eng.CountConnections()
	default:
		return 0
	}
}
