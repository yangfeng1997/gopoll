package network

import (
	"context"
	"sync/atomic"
)

// Server 是业务侧服务端句柄，具体后端由构造 NewServer 时传入的
// ServerAdapterFactory 决定（如 gnetadapter.NewServerFactory）。
type Server interface {
	// Serve 阻塞监听并处理连接，直至 ctx 被取消或发生致命错误。
	Serve(ctx context.Context) error
	// Shutdown 优雅关闭服务端。
	Shutdown(ctx context.Context) error
	// Count 返回当前活跃连接数。
	Count() int
}

// server 是 Server 的核心实现：持有配置与 Handler，实现 Delegate 以便
// adapter 在连接建立时换取核心 Conn；实际的监听/事件循环全部委托给
// 内部的 ServerAdapter。
type server struct {
	cfg     ServerConfig
	handler Handler
	adapter ServerAdapter
	nextID  atomic.Uint64
}

var _ Delegate = (*server)(nil)

// NewServer 依据 cfg、业务 h 与后端工厂 af 构造一个 Server。
// af 通常来自某个 adapter 子包，例如 gnetadapter.NewServerFactory(opts)。
func NewServer(cfg ServerConfig, h Handler, af ServerAdapterFactory) (Server, error) {
	if h == nil {
		return nil, ErrInvalidOption
	}
	if af == nil {
		return nil, ErrInvalidOption
	}
	s := &server{cfg: cfg.normalize(), handler: h}
	a, err := af(s.cfg, s)
	if err != nil {
		return nil, err
	}
	s.adapter = a
	return s, nil
}

func (s *server) Codec() Codec     { return s.cfg.Codec }
func (s *server) Handler() Handler { return s.handler }
func (s *server) NewConn(io ConnIO) Conn {
	id := s.nextID.Add(1)
	return newSession(id, io, s.cfg.Codec, s.handler)
}

func (s *server) Serve(ctx context.Context) error    { return s.adapter.Serve(ctx) }
func (s *server) Shutdown(ctx context.Context) error { return s.adapter.Shutdown(ctx) }
func (s *server) Count() int                         { return s.adapter.Count() }
