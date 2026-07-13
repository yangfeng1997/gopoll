//go:build linux && amd64

// Package server 提供 Server——gopoll 的入站（accept）网络编排实体。
// Server 拥有 listener、acceptor、eventloop group，对外暴露
// Listen/Shutdown/GracefulShutdown/Wait 的生命周期，并通过 MaxConnections
// 与分层背压实施入站准入。出站连接（dial）由独立的 client 包承担
package server

import (
	"gopoll/network/connection"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"

	"golang.org/x/sys/unix"

	"gopoll/network/acceptor"
	"gopoll/network/eventloop"
	"gopoll/network/internal/logging"
	neterr "gopoll/network/errors"
	"gopoll/network/listener"
	"gopoll/network/option"
	"gopoll/network/packet"
)

type serverState uint8

const (
	serverNew serverState = iota
	serverStarting
	serverListening
	serverShutdown
)

type Server struct {
	opt     option.NetworkOption
	handler connection.EventHandler
	logger  logging.Logger
	metrics logging.Metrics

	mu           sync.Mutex
	state        serverState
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

// countingHandler 包装用户 handler，为 MaxConnections 准入控制维护 server 的活动连接计数器
// 所有方法转发给底层 handler，仅 OnOpen/OnClose 调整计数器
type countingHandler struct {
	inner connection.EventHandler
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

func New(opt option.NetworkOption, h connection.EventHandler) *Server {
	opt = opt.Normalize()
	return &Server{
		opt:     opt,
		handler: h,
		logger:  opt.Observability.Logger,
		metrics: opt.Observability.Metrics,
		shutdownDone: make(chan struct{}),
	}
}

func (s *Server) Listen() (net.Addr, error) {
	s.mu.Lock()
	if s.handler == nil {
		s.mu.Unlock()
		return nil, fmt.Errorf("%w: nil handler", neterr.ErrInvalidOption)
	}
	if s.state != serverNew {
		s.mu.Unlock()
		return nil, fmt.Errorf("%w: server already listening, starting, or shut down", neterr.ErrInvalidOption)
	}
	s.state = serverStarting
	s.startDone = make(chan struct{})
	startDone := s.startDone
	s.mu.Unlock()

	if gate := s.listenGateForTest; gate != nil {
		<-gate
	}
	ln, err := listener.New(s.opt.Listener)
	if err != nil {
		return nil, s.failStart(startDone, err)
	}
	newGroup := s.groupForTest
	if newGroup == nil {
		newGroup = eventloop.NewGroup
	}
	group := newGroup(s.opt)
	group.SetFatalHook(s.handleFatal)
	if err := group.Start(); err != nil {
		_ = ln.Close()
		return nil, s.failStart(startDone, err)
	}
	acceptGate := make(chan struct{})
	newAcceptor := s.acceptorForTest
	if newAcceptor == nil {
		newAcceptor = func(fd int, onAccept acceptor.OnAccept, opt option.ListenerOption, onFatal acceptor.OnFatal) *acceptor.Acceptor {
			return acceptor.New(fd, onAccept, onFatal, opt)
		}
	}
	acc := newAcceptor(ln.FD(), func(fd int, _ unix.Sockaddr) error {
		<-acceptGate
		return s.onAccept(fd)
	}, s.opt.Listener, s.handleFatal)

	s.mu.Lock()
	if s.state != serverStarting {
		s.mu.Unlock()
		close(acceptGate)
		acc.Stop()
		_ = ln.Close()
		_ = group.Stop()
		_ = group.Wait()
		s.finishStart(startDone, serverShutdown, nil, nil, nil)
		return nil, fmt.Errorf("%w: server shut down during Listen", neterr.ErrClosed)
	}
	s.ln, s.group, s.acc = ln, group, acc
	// 包装用户 handler，使 server 可以通过活动连接计数器实施 MaxConnections 准入控制
	s.handler = &countingHandler{inner: s.handler, count: &s.connCount}
	s.mu.Unlock()

	if err := acc.Start(); err != nil {
		close(acceptGate)
		_ = ln.Close()
		_ = group.Stop()
		_ = group.Wait()
		return nil, s.failStart(startDone, err)
	}
	if gate := s.startGateForTest; gate != nil {
		<-gate
	}

	s.mu.Lock()
	if s.state != serverStarting {
		s.mu.Unlock()
		close(acceptGate)
		acc.Stop()
		_ = ln.Close()
		_ = group.Stop()
		_ = group.Wait()
		s.finishStart(startDone, serverShutdown, nil, nil, nil)
		return nil, fmt.Errorf("%w: server shut down during Listen", neterr.ErrClosed)
	}
	s.state = serverListening
	s.startDone = nil
	addr := ln.Addr
	close(acceptGate)
	close(startDone)
	s.mu.Unlock()
	return addr, nil
}

func (s *Server) failStart(startDone chan struct{}, cause error) error {
	s.mu.Lock()
	shutdown := s.state == serverShutdown
	s.mu.Unlock()
	state := serverNew
	if shutdown {
		state = serverShutdown
	}
	s.finishStart(startDone, state, nil, nil, nil)
	if shutdown {
		return fmt.Errorf("%w: server shut down during Listen: %v", neterr.ErrClosed, cause)
	}
	return cause
}

func (s *Server) finishStart(done chan struct{}, state serverState, ln *listener.Listener, group *eventloop.EventLoopGroup, acc *acceptor.Acceptor) {
	s.mu.Lock()
	if s.state == serverShutdown {
		state, ln, group, acc = serverShutdown, nil, nil, nil
	}
	s.state, s.ln, s.group, s.acc, s.startDone = state, ln, group, acc, nil
	close(done)
	s.mu.Unlock()
}

func (s *Server) handleFatal(err error) {
	if err == nil {
		return
	}
	if s.logger != nil {
		s.logger.Printf("server: fatal: %v", err)
	}
	s.mu.Lock()
	s.fatalErr = errors.Join(s.fatalErr, err)
	s.mu.Unlock()
	_ = s.Shutdown()
}

func (s *Server) Shutdown() error {
	s.mu.Lock()
	if s.state == serverShutdown {
		s.mu.Unlock()
		return nil
	}
	previous := s.state
	s.state = serverShutdown
	startDone := s.startDone
	s.mu.Unlock()
	s.shutdownOnce.Do(func() { go s.teardown(previous, startDone) })
	return nil
}

// GracefulShutdown 停止接受新连接，然后启动关闭流程
// 现有连接在 fd 释放前会在 loop 清理过程中排空待发送数据，因此排队的消息不会被静默丢弃
// 它是幂等的且非阻塞的，调用 Wait 可阻塞等待完成
func (s *Server) GracefulShutdown() error {
	s.mu.Lock()
	ln, acc := s.ln, s.acc
	s.mu.Unlock()
	// 先停止接受连接，以便在排空期间不会有新连接到达
	if acc != nil {
		acc.Stop()
		acc.Wait()
	}
	if ln != nil {
		_ = ln.Close()
	}
	return s.Shutdown()
}

func (s *Server) Wait() error {
	<-s.shutdownDone
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.waitErr
}

func (s *Server) teardown(previous serverState, startDone <-chan struct{}) {
	if previous == serverStarting && startDone != nil {
		<-startDone
	}
	s.mu.Lock()
	ln, acc, group := s.ln, s.acc, s.group
	s.ln, s.acc, s.group = nil, nil, nil
	s.mu.Unlock()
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
	s.mu.Lock()
	s.waitErr = errors.Join(s.fatalErr, stopErr, waitErr)
	s.mu.Unlock()
	close(s.shutdownDone)
}

func (s *Server) onAccept(fd int) error {
	s.mu.Lock()
	if s.state != serverListening {
		s.mu.Unlock()
		_ = unix.Close(fd)
		return neterr.ErrClosed
	}
	group := s.group
	h := s.handler
	maxConn := s.opt.Connection.MaxConnections
	runtimeHard := s.opt.Backpressure.RuntimeHardLimit
	s.mu.Unlock()

	// MaxConnections 准入控制：非零限制值会约束活动连接数
	// 此检查是快照式的，并发 accept 可能短暂超限，这对于软准入上限是可以接受的
	if maxConn > 0 && s.connCount.Load() >= int64(maxConn) {
		_ = unix.Close(fd)
		return neterr.ErrClosed
	}
	// Runtime 级别的背压：如果所有 loop 的待处理字节总数超过 runtime 硬限制，则拒绝新连接直到负载降低
	if runtimeHard > 0 && group != nil && group.TotalPending() > int64(runtimeHard) {
		_ = unix.Close(fd)
		return neterr.ErrClosed
	}
	loop := group.Pick()
	if s.metrics != nil {
		s.metrics.IncrAccepted(1)
	}
	return loop.RegisterAccepted(fd, h)
}

func (s *Server) ActiveConnections() int {
	s.mu.Lock()
	group := s.group
	s.mu.Unlock()
	if group == nil {
		return 0
	}
	total := 0
	for _, count := range group.ConnectionCounts() {
		total += count
	}
	return total
}

func (s *Server) ConnectionCounts() []int {
	s.mu.Lock()
	group := s.group
	s.mu.Unlock()
	if group == nil {
		return nil
	}
	return group.ConnectionCounts()
}

// Addr 返回绑定的监听地址，Listen 完成前返回 nil
func (s *Server) Addr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln == nil {
		return nil
	}
	return s.ln.Addr
}
