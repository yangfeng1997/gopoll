//go:build linux && amd64

package gnetadapter

import (
	"context"
	"fmt"

	"github.com/panjf2000/gnet/v2"

	"gopoll/third_repo/network"
)

// serverAdapter 是基于 gnet.Run 的 network.ServerAdapter 实现。
//
// eng 只被 Serve 内部的 goroutine 写入一次，随后关闭 ready；Count/Shutdown
// 可能在任意其他 goroutine 被调用，必须先 <-ready 才能读取 eng——channel
// 的 close-happens-before-receive 语义是这里唯一的同步点，缺了它会在
// Serve 所在 goroutine 与调用方 goroutine 之间构成对 eng 的数据竞争
// （gnet.Engine 内部持有的 *engine 指针本身不是并发发布安全的）。
type serverAdapter struct {
	cfg  network.ServerConfig
	opts Options
	eh   *eventHandler

	ready chan struct{}
	eng   gnet.Engine
}

var _ network.ServerAdapter = (*serverAdapter)(nil)

// NewServerFactory 返回一个 network.ServerAdapterFactory，供
// network.NewServer(cfg, handler, gnetadapter.NewServerFactory(opts)) 使用。
func NewServerFactory(opts Options) network.ServerAdapterFactory {
	return func(cfg network.ServerConfig, d network.Delegate) (network.ServerAdapter, error) {
		return &serverAdapter{
			cfg:   cfg,
			opts:  opts,
			ready: make(chan struct{}),
			eh: &eventHandler{
				delegate:    d,
				tick:        cfg.Tick,
				engineReady: make(chan gnet.Engine, 1),
			},
		}, nil
	}
}

// Serve 阻塞运行 gnet 引擎，直至 ctx 被取消或 gnet.Run 返回致命错误。
func (s *serverAdapter) Serve(ctx context.Context) error {
	protoAddr := buildProtoAddr(s.cfg.Network, s.cfg.Address)

	runErr := make(chan error, 1)
	go func() {
		// enableTicker 恒为 true：借用 gnet ticker goroutine 的启动时序
		// 安全地投递 OnBoot 期间拿到的 Engine，见 event.go 的注释。
		runErr <- gnet.Run(s.eh, protoAddr, s.opts.toGnetOptions(true)...)
	}()

	select {
	case eng := <-s.eh.engineReady:
		// s.eng 只在这里写入一次，随后 close(s.ready)；Count/Shutdown
		// 必须先从 s.ready 接收到关闭信号才能读取 s.eng——由此建立的
		// happens-before 关系是本类型唯一需要的同步点。
		s.eng = eng
		close(s.ready)
	case err := <-runErr:
		return err
	case <-ctx.Done():
		// ctx 在引擎完成启动前已被取消：仍需等待 OnBoot/首次 OnTick 拿到
		// Engine 才能调用 Stop（gnet.Run 在此之前无法被中断）。
		select {
		case eng := <-s.eh.engineReady:
			s.eng = eng
			close(s.ready)
		case err := <-runErr:
			return err
		}
		_ = s.eng.Stop(context.Background())
		return <-runErr
	}

	select {
	case <-ctx.Done():
		_ = s.eng.Stop(context.Background())
		return <-runErr
	case err := <-runErr:
		return err
	}
}

// Shutdown 优雅关闭：等待既有连接处理完毕（或 ctx 超时/取消）。
func (s *serverAdapter) Shutdown(ctx context.Context) error {
	select {
	case <-s.ready:
		return s.eng.Stop(ctx)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Count 返回当前活跃连接数。Serve 尚未完成启动（Engine 还未就绪）时
// 阻塞等待——这一窗口在实践中极短（gnet 的首次 OnTick 几乎立即触发），
// 调用方通常已在 Serve 开始运行之后才会调用 Count。
func (s *serverAdapter) Count() int {
	<-s.ready
	return s.eng.CountConnections()
}

// buildProtoAddr 把 network.ServerConfig 的 Network/Address 映射为
// gnet.Run 要求的 "scheme://addr" 形式；"uds" 是本库对 gnet "unix" 的别名。
func buildProtoAddr(netw, address string) string {
	scheme := netw
	switch scheme {
	case "":
		scheme = "tcp"
	case "uds":
		scheme = "unix"
	}
	return fmt.Sprintf("%s://%s", scheme, address)
}
