//go:build linux && amd64

// Package module 提供 NetworkModule 生命周期容器，它拥有 Reactor 并通过 Init/AfterInit/BeforeShutdown/Shutdown 驱动它
// 这是外部应用程序生命周期管理者的集成点，公开的稳定 API 位于 gopoll/network/api 包
package module

import (
	"gopoll/network/connection"
	"fmt"
	"net"
	"sync"
	"time"

	neterr "gopoll/network/errors"
	"gopoll/network/option"
	"gopoll/network/reactor"
)

// Conn 描述 NetworkModule 的生命周期状态
type Conn uint8

const (
	StateNew Conn = iota
	StateInited
	StateRunning
	StateDraining
	StateShutdown
)

// NetworkModule 拥有 Reactor 并通过确定性的生命周期驱动它
// 应用程序生命周期管理者从单个 goroutine 调用生命周期方法是安全的
// Shutdown/Wait 也可以在 handler 内部作为可重入的关闭触发器并发调用
type NetworkModule struct {
	opt     option.NetworkOption
	handler connection.Handler

	mu    sync.Mutex
	state Conn
	r     *reactor.Reactor
	addr  net.Addr
}

// New 构造一个 NetworkModule，option 会被规范化，handler 驱动所有连接事件
// 在模块开始服务之前必须调用 Listen/Init
func New(opt option.NetworkOption, h connection.Handler) *NetworkModule {
	return &NetworkModule{opt: opt, handler: h}
}

// Init 验证配置并构造 Reactor，但不启动它
func (m *NetworkModule) Init() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state != StateNew {
		return fmt.Errorf("%w: module already initialized", neterr.ErrInvalidOption)
	}
	if m.handler == nil {
		return fmt.Errorf("%w: nil handler", neterr.ErrInvalidOption)
	}
	m.r = reactor.New(m.opt, m.handler)
	m.state = StateInited
	return nil
}

// AfterInit 开始监听和接受连接，将模块状态转换为 Running 并返回绑定地址
func (m *NetworkModule) AfterInit() (net.Addr, error) {
	m.mu.Lock()
	if m.state != StateInited {
		m.mu.Unlock()
		return nil, fmt.Errorf("%w: module not inited", neterr.ErrInvalidOption)
	}
	m.mu.Unlock()
	addr, err := m.r.Listen()
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	m.addr = addr
	m.state = StateRunning
	m.mu.Unlock()
	return addr, nil
}

// BeforeShutdown 停止接受新连接并开始排空现有连接
// 它是非阻塞的，调用 Shutdown 来释放资源
func (m *NetworkModule) BeforeShutdown() error {
	m.mu.Lock()
	if m.state != StateRunning {
		m.mu.Unlock()
		return nil
	}
	m.state = StateDraining
	r := m.r
	m.mu.Unlock()
	if r != nil {
		return r.GracefulShutdown()
	}
	return nil
}

// Shutdown 释放所有资源，它是幂等的且非阻塞的
// 调用 Wait 可阻塞等待完成，可在 handler 内部安全调用（可重入）
func (m *NetworkModule) Shutdown() error {
	m.mu.Lock()
	if m.state == StateShutdown {
		m.mu.Unlock()
		return nil
	}
	m.state = StateShutdown
	r := m.r
	m.mu.Unlock()
	if r != nil {
		return r.Shutdown()
	}
	return nil
}

// Wait 阻塞直到关闭完成，返回聚合后的 reactor 错误
func (m *NetworkModule) Wait() error {
	m.mu.Lock()
	r := m.r
	m.mu.Unlock()
	if r == nil {
		return nil
	}
	return r.Wait()
}

// Dial 发起出站连接，参见 Reactor.Dial
func (m *NetworkModule) Dial(network, address string, h connection.Handler, timeout time.Duration, onConnect func(connection.Connection, error)) error {
	m.mu.Lock()
	r := m.r
	m.mu.Unlock()
	if r == nil {
		return fmt.Errorf("%w: module not running", neterr.ErrClosed)
	}
	return r.Dial(network, address, h, timeout, onConnect)
}

// Addr 返回绑定的监听地址，AfterInit 之前返回 nil
func (m *NetworkModule) Addr() net.Addr {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.addr
}

// Conn 返回当前生命周期状态
func (m *NetworkModule) Conn() Conn {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.state
}
