package network

import (
	"context"
	"sync/atomic"
)

// Client 是业务侧客户端句柄，与 Server 完全独立、互不依赖，可单独连接
// 任意（协议兼容的）远端服务端。具体后端由构造 NewClient 时传入的
// ClientAdapterFactory 决定（如 gnetadapter.NewClientFactory）。
type Client interface {
	// Start 启动客户端事件循环，须在 Dial 前调用一次。
	Start(ctx context.Context) error
	// Dial 拨号连接远端地址，成功后返回可用于收发的 Conn。
	Dial(ctx context.Context, network, address string) (Conn, error)
	// Close 停止客户端事件循环，关闭其下所有连接。
	Close() error
}

// client 是 Client 的核心实现，结构与 server 对称：持有配置与 Handler，
// 实现 Delegate，实际拨号/事件循环委托给内部 ClientAdapter。
type client struct {
	cfg     ClientConfig
	handler Handler
	adapter ClientAdapter
	nextID  atomic.Uint64
}

var _ Delegate = (*client)(nil)

// NewClient 依据 cfg、业务 h 与后端工厂 af 构造一个 Client。
func NewClient(cfg ClientConfig, h Handler, af ClientAdapterFactory) (Client, error) {
	if h == nil {
		return nil, ErrInvalidOption
	}
	if af == nil {
		return nil, ErrInvalidOption
	}
	c := &client{cfg: cfg.normalize(), handler: h}
	a, err := af(c.cfg, c)
	if err != nil {
		return nil, err
	}
	c.adapter = a
	return c, nil
}

func (c *client) Codec() Codec     { return c.cfg.Codec }
func (c *client) Handler() Handler { return c.handler }
func (c *client) NewConn(io ConnIO) Conn {
	id := c.nextID.Add(1)
	return newSession(id, io, c.cfg.Codec, c.handler)
}

func (c *client) Start(ctx context.Context) error { return c.adapter.Start(ctx) }
func (c *client) Close() error                    { return c.adapter.Stop(context.Background()) }

func (c *client) Dial(ctx context.Context, network, address string) (Conn, error) {
	return c.adapter.Dial(ctx, network, address)
}
