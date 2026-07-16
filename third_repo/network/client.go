package network

import (
	"context"

	gnet "github.com/panjf2000/gnet/v2"
)

// dialSignal 是 Client.Dial 与 OnOpen 之间传递握手结果的一次性通道。
// Client.Dial 把 *dialSignal 作为 gnet.Conn 的初始 Context 传入（经
// DialContext 的 ctx 参数），OnOpen 识别到后把 *Conn 或 err 投递回来
type dialSignal struct {
	result chan dialResult
}

type dialResult struct {
	conn *Conn
	err  error
}

// Client 是业务侧客户端句柄，与 Server 完全独立。可单独拨号连接任意
// （协议兼容的）远端。底层用 gnet.Client（独立事件循环）
type Client struct {
	*handlerCore
	numEventLoop int
	cli          *gnet.Client
}

// NewClient 构造一个 gnet 后端的 Client。
//   - codec: 帧编解码器
//   - numEventLoop: 事件循环数，0 = gnet 默认
//   - h: 事件处理器（OnPacket 必需，OnOpen/OnClose 可选 nil = no-op）
func NewClient(codec Codec, numEventLoop int, h Handler) (*Client, error) {
	core := &handlerCore{
		codec:   codec,
		handler: h,
	}
	gopts := []gnet.Option{gnet.WithTicker(true)}
	if numEventLoop > 0 {
		gopts = append(gopts, gnet.WithNumEventLoop(numEventLoop))
	}
	cli, err := gnet.NewClient(core, gopts...)
	if err != nil {
		return nil, err
	}
	return &Client{handlerCore: core, numEventLoop: numEventLoop, cli: cli}, nil
}

// Start 启动客户端事件循环，须在 Dial 前调用
func (c *Client) Start(ctx context.Context) error {
	return c.cli.Start()
}

// Dial 拨号连接远端。同步阻塞至连接建立（或失败/ctx 取消）。
// 成功后返回 *Conn，可用于 WriteDirect（in-loop）/Send（off-loop）
func (c *Client) Dial(ctx context.Context, network, address string) (*Conn, error) {
	sig := &dialSignal{result: make(chan dialResult, 1)}
	gc, err := c.cli.DialContext(network, address, sig)
	if err != nil {
		return nil, err
	}
	select {
	case r := <-sig.result:
		if r.err != nil {
			return nil, r.err
		}
		return r.conn, nil
	case <-ctx.Done():
		_ = gc.Close()
		return nil, ctx.Err()
	}
}

// Close 停止客户端事件循环，关闭其下所有连接
func (c *Client) Close() error {
	return c.cli.Stop()
}
