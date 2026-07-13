//go:build linux && amd64

// Package client 提供 Client——gopoll 的出站连接（dial）角色。
//
// Client 拥有自己的 EventLoopGroup（默认 1 个 loop，出站连接数通常很少；
// 如需更多可显式设置 opt.EventLoop.NumEventLoop），通过 Dial 发起非阻塞
// 连接，已建立的连接或错误经 onConnect 回调交付。
//
// Client 不接受入站连接，也不做 MaxConnections 准入——出站连接数由调用方
// 控制。独立的客户端进程（如游戏客户端连网关）只用 Client，无需 Server。
// 需同时 accept 与 dial 的后端可同进程各持一个 Server 与 Client
// （Phase 1 起 connection 包无进程级全局路由，多 engine 可共存）。
package client

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"gopoll/network/connection"
	"gopoll/network/connector"
	"gopoll/network/eventloop"
	"gopoll/network/internal/logging"
	neterr "gopoll/network/errors"
	"gopoll/network/option"
)

type clientState uint8

const (
	clientNew clientState = iota
	clientStarting
	clientRunning
	clientShutdown
)

// Client 是出站连接角色，拥有自己的 EventLoopGroup
type Client struct {
	opt    option.NetworkOption
	logger logging.Logger

	mu           sync.Mutex
	state        clientState
	startDone    chan struct{}
	shutdownDone chan struct{}
	group        *eventloop.EventLoopGroup
	shutdownOnce sync.Once
	waitErr      error
	fatalErr     error

	// groupForTest 是测试接缝：注入自定义 group 工厂以注入 fatal
	groupForTest func(option.NetworkOption) *eventloop.EventLoopGroup
}

// New 构造一个 Client。默认 1 个 EventLoop（出站连接数通常很少）；
// 如需更多 loop 可在 opt.EventLoop.NumEventLoop 显式指定
func New(opt option.NetworkOption) *Client {
	if opt.EventLoop.NumEventLoop <= 0 {
		opt.EventLoop.NumEventLoop = 1
	}
	opt = opt.Normalize()
	return &Client{
		opt:          opt,
		logger:       opt.Observability.Logger,
		shutdownDone: make(chan struct{}),
	}
}

// Start 启动 Client 的 EventLoopGroup，使其可 Dial。非阻塞；Shutdown 可并发触发
func (c *Client) Start() error {
	c.mu.Lock()
	if c.state != clientNew {
		c.mu.Unlock()
		return fmt.Errorf("%w: client already started or shut down", neterr.ErrInvalidOption)
	}
	c.state = clientStarting
	c.startDone = make(chan struct{})
	startDone := c.startDone
	c.mu.Unlock()

	newGroup := c.groupForTest
	if newGroup == nil {
		newGroup = eventloop.NewGroup
	}
	group := newGroup(c.opt)
	group.SetFatalHook(c.handleFatal)
	if err := group.Start(); err != nil {
		return c.failStart(startDone, err)
	}

	c.mu.Lock()
	if c.state != clientStarting {
		c.mu.Unlock()
		_ = group.Stop()
		_ = group.Wait()
		c.finishStart(startDone, clientShutdown, nil)
		return fmt.Errorf("%w: client shut down during Start", neterr.ErrClosed)
	}
	c.group = group
	c.state = clientRunning
	c.startDone = nil
	close(startDone)
	c.mu.Unlock()
	return nil
}

func (c *Client) failStart(startDone chan struct{}, cause error) error {
	c.mu.Lock()
	shutdown := c.state == clientShutdown
	c.mu.Unlock()
	state := clientNew
	if shutdown {
		state = clientShutdown
	}
	c.finishStart(startDone, state, nil)
	if shutdown {
		return fmt.Errorf("%w: client shut down during Start: %v", neterr.ErrClosed, cause)
	}
	return cause
}

func (c *Client) finishStart(done chan struct{}, state clientState, group *eventloop.EventLoopGroup) {
	c.mu.Lock()
	if c.state == clientShutdown {
		state, group = clientShutdown, nil
	}
	c.state, c.group, c.startDone = state, group, nil
	close(done)
	c.mu.Unlock()
}

func (c *Client) handleFatal(err error) {
	if err == nil {
		return
	}
	if c.logger != nil {
		c.logger.Printf("client: fatal: %v", err)
	}
	c.mu.Lock()
	c.fatalErr = errors.Join(c.fatalErr, err)
	c.mu.Unlock()
	_ = c.Shutdown()
}

// Shutdown 立即释放所有资源，幂等且非阻塞。调用 Wait 可阻塞等待完成
func (c *Client) Shutdown() error {
	c.mu.Lock()
	if c.state == clientShutdown {
		c.mu.Unlock()
		return nil
	}
	previous := c.state
	c.state = clientShutdown
	startDone := c.startDone
	c.mu.Unlock()
	c.shutdownOnce.Do(func() { go c.teardown(previous, startDone) })
	return nil
}

func (c *Client) Wait() error {
	<-c.shutdownDone
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.waitErr
}

func (c *Client) teardown(previous clientState, startDone <-chan struct{}) {
	if previous == clientStarting && startDone != nil {
		<-startDone
	}
	c.mu.Lock()
	group := c.group
	c.group = nil
	c.mu.Unlock()
	var stopErr, waitErr error
	if group != nil {
		stopErr = group.Stop()
		waitErr = group.Wait()
	}
	c.mu.Lock()
	c.waitErr = errors.Join(c.fatalErr, stopErr, waitErr)
	c.mu.Unlock()
	close(c.shutdownDone)
}

// Dial 向给定地址发起非阻塞出站连接，并将已建立的连接（或错误）经 onConnect 交付。
// 它通过负载感知的 Pick 在本 Client 的 group 中选 loop，由 connector 创建非阻塞
// socket，再注册即时连接（loopback）或连接完成事件及超时。当前版本不重试失败的拨号。
//
// onConnect 在所属 EventLoop goroutine 中调用，失败时（包括超时或拒绝）会收到
// nil 连接和非 nil 错误。h 作为该 dialed 连接的消息/错误 handler
func (c *Client) Dial(network, address string, h connection.EventHandler, timeout time.Duration, onConnect func(connection.Connection, error)) error {
	c.mu.Lock()
	if c.state != clientRunning {
		c.mu.Unlock()
		return fmt.Errorf("%w: client not running", neterr.ErrClosed)
	}
	group := c.group
	tick := c.opt.Timer.Tick
	c.mu.Unlock()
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
	switch res.Outcome {
	case connector.OutcomeImmediate:
		return loop.RegisterDialed(res.FD, h, onConnect)
	case connector.OutcomeInProgress:
		return loop.RegisterConnecting(res.FD, h, timeoutTicks, onConnect)
	default:
		_ = unix.Close(res.FD)
		go onConnect(nil, neterr.ErrInvalidOption)
		return nil
	}
}

// ActiveConnections 返回 Client 当前活动出站连接总数
func (c *Client) ActiveConnections() int {
	c.mu.Lock()
	group := c.group
	c.mu.Unlock()
	if group == nil {
		return 0
	}
	total := 0
	for _, count := range group.ConnectionCounts() {
		total += count
	}
	return total
}
