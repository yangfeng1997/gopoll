//go:build linux && amd64

package gnetadapter

import (
	"context"

	"github.com/panjf2000/gnet/v2"

	"gopoll/third_repo/network"
)

// clientAdapter 是基于 gnet 官方 Client 的 network.ClientAdapter 实现：
// 独立于任何 Server，可单独拨号连接任意（协议兼容的）远端。
type clientAdapter struct {
	opts Options
	eh   *eventHandler
	cli  *gnet.Client
}

var _ network.ClientAdapter = (*clientAdapter)(nil)

// NewClientFactory 返回一个 network.ClientAdapterFactory，供
// network.NewClient(cfg, handler, gnetadapter.NewClientFactory(opts)) 使用。
func NewClientFactory(opts Options) network.ClientAdapterFactory {
	return func(cfg network.ClientConfig, d network.Delegate) (network.ClientAdapter, error) {
		eh := &eventHandler{delegate: d, tick: cfg.Tick}
		// client 场景 eh.engineReady 恒为 nil（无需对外暴露 Engine），
		// 因此只在业务确实配置了 Tick 时才开启 gnet ticker。
		cli, err := gnet.NewClient(eh, opts.toGnetOptions(cfg.Tick > 0)...)
		if err != nil {
			return nil, err
		}
		return &clientAdapter{opts: opts, eh: eh, cli: cli}, nil
	}
}

// Start 启动客户端事件循环，须在 Dial 前调用一次。
func (c *clientAdapter) Start(ctx context.Context) error {
	return c.cli.Start()
}

// Stop 停止客户端事件循环，关闭其下所有连接。
func (c *clientAdapter) Stop(ctx context.Context) error {
	return c.cli.Stop()
}

// Dial 拨号连接远端地址。
//
// gnet.Client.DialContext 允许附带一个 ctx any，在 EventHandler.OnOpen 中
// 可通过 gnet.Conn.Context() 取回——这正是 eventHandler.OnOpen 用来区分
// "这是一次 Dial 握手" 的机制：调用方把 *dialSignal 作为该 ctx 传入，
// OnOpen 识别到后，在完成 Handler.OnOpen 回调（可能拒绝）后，把最终结果
// （成功的 network.Conn 或错误）投递到 dialSignal.result，本方法据此返回。
//
// gnet.Client.DialContext 本身是同步阻塞至连接建立（或失败）才返回，
// 因此这里的 OnOpen 早已在 DialContext 返回前完成并写入了 result——
// 用带缓冲 1 的 channel 读取即可，无需真正等待，只是为了支持 ctx 取消。
func (c *clientAdapter) Dial(ctx context.Context, netw, address string) (network.Conn, error) {
	sig := &dialSignal{result: make(chan dialResult, 1)}

	gc, err := c.cli.DialContext(netw, address, sig)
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
