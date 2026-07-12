//go:build linux && amd64

package reactor

import (
	"gopoll/network/connection"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	"gopoll/network/acceptor"
	"gopoll/network/connector"
	"gopoll/network/eventloop"
	"gopoll/network/internal/logging"
	neterr "gopoll/network/errors"
	"gopoll/network/listener"
	"gopoll/network/option"
	"gopoll/network/packet"
)

type reactorState uint8

const (
	reactorNew reactorState = iota
	reactorStarting
	reactorListening
	reactorShutdown
)

type Reactor struct {
	opt     option.NetworkOption
	handler connection.Handler
	logger  logging.Logger
	metrics logging.Metrics

	mu           sync.Mutex
	state        reactorState
	startDone    chan struct{}
	shutdownDone chan struct{}
	ln           *listener.Listener
	group        *eventloop.EventLoopGroup
	acc          *acceptor.Acceptor
	shutdownOnce sync.Once
	waitErr      error
	fatalErr     error

	// connCount 是已接受连接的活动计数，用于 MaxConnections 准入控制
	// 由 countingHandler 在 OnOpen 时递增，OnClose 时递减
	connCount atomic.Int64

	listenGateForTest <-chan struct{}
	startGateForTest  <-chan struct{}
	groupForTest      func(option.NetworkOption) *eventloop.EventLoopGroup
	acceptorForTest   func(int, acceptor.OnAccept, option.ListenerOption, acceptor.OnFatal) *acceptor.Acceptor
}

// countingHandler 包装用户 handler，为 MaxConnections 准入控制维护 reactor 的活动连接计数器
// 所有方法转发给底层 handler，仅 OnOpen/OnClose 调整计数器
type countingHandler struct {
	inner connection.Handler
	count *atomic.Int64
}

func (c *countingHandler) OnOpen(conn connection.Connection) {
	c.count.Add(1)
	c.inner.OnOpen(conn)
}

func (c *countingHandler) OnPacket(conn connection.Connection, p packet.PacketView) {
	c.inner.OnPacket(conn, p)
}

func (c *countingHandler) OnClose(conn connection.Connection, err error) {
	c.count.Add(-1)
	c.inner.OnClose(conn, err)
}

func (c *countingHandler) OnError(conn connection.Connection, err error) {
	c.inner.OnError(conn, err)
}

func New(opt option.NetworkOption, h connection.Handler) *Reactor {
	opt = opt.Normalize()
	return &Reactor{
		opt:     opt,
		handler: h,
		logger:  opt.Observability.Logger,
		metrics: opt.Observability.Metrics,
		shutdownDone: make(chan struct{}),
	}
}

func (r *Reactor) Listen() (net.Addr, error) {
	r.mu.Lock()
	if r.handler == nil {
		r.mu.Unlock()
		return nil, fmt.Errorf("%w: nil handler", neterr.ErrInvalidOption)
	}
	if r.state != reactorNew {
		r.mu.Unlock()
		return nil, fmt.Errorf("%w: reactor already listening, starting, or shut down", neterr.ErrInvalidOption)
	}
	r.state = reactorStarting
	r.startDone = make(chan struct{})
	startDone := r.startDone
	r.mu.Unlock()

	if gate := r.listenGateForTest; gate != nil {
		<-gate
	}
	ln, err := listener.Listen(r.opt.Listener)
	if err != nil {
		return nil, r.failStart(startDone, err)
	}
	newGroup := r.groupForTest
	if newGroup == nil {
		newGroup = eventloop.NewGroup
	}
	group := newGroup(r.opt)
	group.SetFatalHook(r.handleFatal)
	if err := group.Start(); err != nil {
		_ = ln.Close()
		return nil, r.failStart(startDone, err)
	}
	acceptGate := make(chan struct{})
	newAcceptor := r.acceptorForTest
	if newAcceptor == nil {
		newAcceptor = func(fd int, onAccept acceptor.OnAccept, opt option.ListenerOption, onFatal acceptor.OnFatal) *acceptor.Acceptor {
			return acceptor.NewWithConfig(fd, onAccept, opt, acceptor.Config{OnFatal: onFatal})
		}
	}
	acc := newAcceptor(ln.FD(), func(fd int, _ unix.Sockaddr) error {
		<-acceptGate
		return r.onAccept(fd)
	}, r.opt.Listener, r.handleFatal)

	r.mu.Lock()
	if r.state != reactorStarting {
		r.mu.Unlock()
		close(acceptGate)
		acc.Stop()
		_ = ln.Close()
		_ = group.Stop()
		_ = group.Wait()
		r.finishStart(startDone, reactorShutdown, nil, nil, nil)
		return nil, fmt.Errorf("%w: reactor shut down during Listen", neterr.ErrClosed)
	}
	r.ln, r.group, r.acc = ln, group, acc
	// 包装用户 handler，使 reactor 可以通过活动连接计数器实施 MaxConnections 准入控制
	r.handler = &countingHandler{inner: r.handler, count: &r.connCount}
	r.mu.Unlock()

	if err := acc.Start(); err != nil {
		close(acceptGate)
		_ = ln.Close()
		_ = group.Stop()
		_ = group.Wait()
		return nil, r.failStart(startDone, err)
	}
	if gate := r.startGateForTest; gate != nil {
		<-gate
	}

	r.mu.Lock()
	if r.state != reactorStarting {
		r.mu.Unlock()
		close(acceptGate)
		acc.Stop()
		_ = ln.Close()
		_ = group.Stop()
		_ = group.Wait()
		r.finishStart(startDone, reactorShutdown, nil, nil, nil)
		return nil, fmt.Errorf("%w: reactor shut down during Listen", neterr.ErrClosed)
	}
	r.state = reactorListening
	r.startDone = nil
	addr := ln.Addr
	close(acceptGate)
	close(startDone)
	r.mu.Unlock()
	return addr, nil
}

func (r *Reactor) failStart(startDone chan struct{}, cause error) error {
	r.mu.Lock()
	shutdown := r.state == reactorShutdown
	r.mu.Unlock()
	state := reactorNew
	if shutdown {
		state = reactorShutdown
	}
	r.finishStart(startDone, state, nil, nil, nil)
	if shutdown {
		return fmt.Errorf("%w: reactor shut down during Listen: %v", neterr.ErrClosed, cause)
	}
	return cause
}

func (r *Reactor) finishStart(done chan struct{}, state reactorState, ln *listener.Listener, group *eventloop.EventLoopGroup, acc *acceptor.Acceptor) {
	r.mu.Lock()
	if r.state == reactorShutdown {
		state, ln, group, acc = reactorShutdown, nil, nil, nil
	}
	r.state, r.ln, r.group, r.acc, r.startDone = state, ln, group, acc, nil
	close(done)
	r.mu.Unlock()
}

func (r *Reactor) handleFatal(err error) {
	if err == nil {
		return
	}
	if r.logger != nil {
		r.logger.Printf("reactor: fatal: %v", err)
	}
	r.mu.Lock()
	r.fatalErr = errors.Join(r.fatalErr, err)
	r.mu.Unlock()
	_ = r.Shutdown()
}

func (r *Reactor) Shutdown() error {
	r.mu.Lock()
	if r.state == reactorShutdown {
		r.mu.Unlock()
		return nil
	}
	previous := r.state
	r.state = reactorShutdown
	startDone := r.startDone
	r.mu.Unlock()
	r.shutdownOnce.Do(func() { go r.teardown(previous, startDone) })
	return nil
}

// GracefulShutdown 停止接受新连接，然后启动关闭流程
// 现有连接在 fd 释放前会在 loop 清理过程中排空待发送数据，因此排队的消息不会被静默丢弃
// 它是幂等的且非阻塞的，调用 Wait 可阻塞等待完成
func (r *Reactor) GracefulShutdown() error {
	r.mu.Lock()
	ln, acc := r.ln, r.acc
	r.mu.Unlock()
	// 先停止接受连接，以便在排空期间不会有新连接到达
	if acc != nil {
		acc.Stop()
		acc.Wait()
	}
	if ln != nil {
		_ = ln.Close()
	}
	return r.Shutdown()
}

func (r *Reactor) Wait() error {
	<-r.shutdownDone
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.waitErr
}

func (r *Reactor) teardown(previous reactorState, startDone <-chan struct{}) {
	if previous == reactorStarting && startDone != nil {
		<-startDone
	}
	r.mu.Lock()
	ln, acc, group := r.ln, r.acc, r.group
	r.ln, r.acc, r.group = nil, nil, nil
	r.mu.Unlock()
	if acc != nil {
		acc.Stop()
		acc.Wait()
	}
	if ln != nil {
		_ = ln.Close()
	}
	var stopErr, waitErr error
	if group != nil {
		stopErr = group.Stop()
		waitErr = group.Wait()
	}
	r.mu.Lock()
	r.waitErr = errors.Join(r.fatalErr, stopErr, waitErr)
	r.mu.Unlock()
	close(r.shutdownDone)
}

func (r *Reactor) onAccept(fd int) error {
	r.mu.Lock()
	if r.state != reactorListening {
		r.mu.Unlock()
		_ = unix.Close(fd)
		return neterr.ErrClosed
	}
	group := r.group
	h := r.handler
	maxConn := r.opt.Connection.MaxConnections
	runtimeHard := r.opt.Backpressure.RuntimeHardLimit
	r.mu.Unlock()

	// MaxConnections 准入控制：非零限制值会约束活动连接数
	// 此检查是快照式的，并发 accept 可能短暂超限，这对于软准入上限是可以接受的
	if maxConn > 0 && r.connCount.Load() >= int64(maxConn) {
		_ = unix.Close(fd)
		return neterr.ErrClosed
	}
	// Runtime 级别的背压：如果所有 loop 的待处理字节总数超过 runtime 硬限制，则拒绝新连接直到负载降低
	if runtimeHard > 0 && group != nil && group.TotalPending() > int64(runtimeHard) {
		_ = unix.Close(fd)
		return neterr.ErrClosed
	}
	loop := group.Pick()
	if r.metrics != nil {
		r.metrics.IncrAccepted(1)
	}
	return loop.RegisterAccepted(fd, h)
}

func (r *Reactor) ActiveConnections() int {
	r.mu.Lock()
	group := r.group
	r.mu.Unlock()
	if group == nil {
		return 0
	}
	total := 0
	for _, count := range group.ConnectionCounts() {
		total += count
	}
	return total
}

func (r *Reactor) ConnectionCounts() []int {
	r.mu.Lock()
	group := r.group
	r.mu.Unlock()
	if group == nil {
		return nil
	}
	return group.ConnectionCounts()
}

// Dial 向给定地址发起非阻塞出站连接，并将已建立的连接（或错误）传递给 onConnect
// 它通过负载感知的 Pick 选择 loop，通过 connector 创建非阻塞 socket
// 然后要么注册即时连接（loopback），要么设置连接完成事件及超时
// 当前版本不会重试失败的拨号
//
// onConnect 在所属的 EventLoop goroutine 中调用，失败时（包括超时或拒绝）会收到 nil 连接和非 nil 错误
func (r *Reactor) Dial(network, address string, h connection.Handler, timeout time.Duration, onConnect func(connection.Connection, error)) error {
	r.mu.Lock()
	if r.state != reactorListening {
		r.mu.Unlock()
		return fmt.Errorf("%w: reactor not listening", neterr.ErrClosed)
	}
	group := r.group
	handlerToUse := r.handler
	tick := r.opt.Timer.Tick
	r.mu.Unlock()
	if h == nil || onConnect == nil {
		return fmt.Errorf("%w: nil dial handler or callback", neterr.ErrInvalidOption)
	}
	res, err := connector.CreateAndConnect(network, address)
	if err != nil {
		// connector.CreateAndConnect 在出错时已关闭 fd
		go onConnect(nil, err)
		return nil
	}
	loop := group.Pick()
	timeoutTicks := uint64(0)
	if timeout > 0 {
		timeoutTicks = uint64(timeout / tick)
		if timeoutTicks == 0 {
			timeoutTicks = 1
		}
	}
	// 将 reactor 的计数包装器（用于准入计账）与拨号调用者的 handler（用于消息分发）组合
	wrapped := &compositeHandler{outer: handlerToUse, inner: h}
	deliver := func(c connection.Connection, err error) { onConnect(c, err) }
	switch res.Outcome {
	case connector.OutcomeImmediate:
		return loop.RegisterDialed(res.FD, wrapped, deliver)
	case connector.OutcomeInProgress:
		return loop.RegisterConnecting(res.FD, wrapped, timeoutTicks, deliver)
	default:
		_ = unix.Close(res.FD)
		go onConnect(nil, neterr.ErrInvalidOption)
		return nil
	}
}

// compositeHandler 将生命周期事件路由经过 reactor 的计数包装器（outer），同时将消息/错误事件分发给拨号专用的 handler（inner）
// 这样可以为拨号连接保持 MaxConnections 计数的准确性
type compositeHandler struct {
	outer connection.Handler // 计数包装器
	inner connection.Handler // 拨号调用者的 handler
}

func (c *compositeHandler) OnOpen(conn connection.Connection)                       { c.outer.OnOpen(conn) }
func (c *compositeHandler) OnPacket(conn connection.Connection, p packet.PacketView) { c.inner.OnPacket(conn, p) }
func (c *compositeHandler) OnClose(conn connection.Connection, err error)           { c.outer.OnClose(conn, err) }
func (c *compositeHandler) OnError(conn connection.Connection, err error) { c.inner.OnError(conn, err) }

// boundAddr 返回绑定的监听地址，Listen 完成前返回 nil
// 仅为测试用的接缝（未导出）
func (r *Reactor) boundAddr() net.Addr {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ln == nil {
		return nil
	}
	return r.ln.Addr
}
