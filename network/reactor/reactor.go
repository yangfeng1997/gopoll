//go:build linux && amd64

package reactor

import (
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
	"gopoll/network/handler"
	"gopoll/network/internal/logging"
	neterr "gopoll/network/internal/errors"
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
	handler handler.Handler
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

	// connCount is the live count of accepted connections, used for
	// MaxConnections admission. Incremented by the counting handler on OnOpen
	// and decremented on OnClose.
	connCount atomic.Int64

	listenGateForTest <-chan struct{}
	startGateForTest  <-chan struct{}
	groupForTest      func(option.NetworkOption) *eventloop.EventLoopGroup
	acceptorForTest   func(int, acceptor.OnAccept, option.ListenerOption, acceptor.OnFatal) *acceptor.Acceptor
}

// countingHandler wraps the user handler to maintain the reactor's live
// connection counter for MaxConnections admission. All methods forward to the
// underlying handler; only OnOpen/OnClose adjust the counter.
type countingHandler struct {
	inner handler.Handler
	count *atomic.Int64
}

func (c *countingHandler) OnOpen(conn handler.Connection) {
	c.count.Add(1)
	c.inner.OnOpen(conn)
}

func (c *countingHandler) OnPacket(conn handler.Connection, p packet.PacketView) {
	c.inner.OnPacket(conn, p)
}

func (c *countingHandler) OnClose(conn handler.Connection, err error) {
	c.count.Add(-1)
	c.inner.OnClose(conn, err)
}

func (c *countingHandler) OnError(conn handler.Connection, err error) {
	c.inner.OnError(conn, err)
}

func New(opt option.NetworkOption, h handler.Handler) *Reactor {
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
	// Wrap the user handler so the reactor can enforce MaxConnections admission
	// via a live connection counter.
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

// GracefulShutdown stops accepting new connections, then initiates shutdown.
// Existing connections drain their pending writes during the loops' cleanup
// before their fds are released, so queued data is not silently dropped. It is
// idempotent and non-blocking; call Wait to block for completion.
func (r *Reactor) GracefulShutdown() error {
	r.mu.Lock()
	ln, acc := r.ln, r.acc
	r.mu.Unlock()
	// Stop accepting first so no new connections arrive during drain.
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

	// MaxConnections admission: a non-zero limit caps the live connection count.
	// The check is a snapshot; concurrent accepts may briefly exceed it, which is
	// acceptable for a soft admission cap.
	if maxConn > 0 && r.connCount.Load() >= int64(maxConn) {
		_ = unix.Close(fd)
		return neterr.ErrClosed
	}
	// Runtime-level backpressure: if aggregate pending bytes across all loops
	// exceed the runtime hard limit, reject new connections until load drains.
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

// Dial initiates a non-blocking outbound connection to the given address and
// delivers the established connection (or an error) to onConnect. It selects a
// loop via load-aware Pick, creates a nonblocking socket via the connector, and
// either registers an immediate connect (loopback) or arms connect-completion
// interest with a timeout. The first version does not retry failed dials.
//
// onConnect is invoked from the owning EventLoop goroutine; it receives a nil
// connection and non-nil error on failure (including timeout or refusal).
func (r *Reactor) Dial(network, address string, h handler.Handler, timeout time.Duration, onConnect func(handler.Connection, error)) error {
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
		// connector.CreateAndConnect already closed the fd on error.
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
	// Compose the reactor's counting wrapper (for admission accounting) with
	// the dial caller's handler (for packet dispatch).
	wrapped := &compositeHandler{outer: handlerToUse, inner: h}
	deliver := func(c handler.Connection, err error) { onConnect(c, err) }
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

// compositeHandler routes lifecycle events through the reactor's counting
// wrapper (outer) while dispatching packet/error events to the dial-specific
// handler (inner). This keeps MaxConnections accounting accurate for dialed
// connections.
type compositeHandler struct {
	outer handler.Handler // counting wrapper
	inner handler.Handler // dial caller's handler
}

func (c *compositeHandler) OnOpen(conn handler.Connection)                       { c.outer.OnOpen(conn) }
func (c *compositeHandler) OnPacket(conn handler.Connection, p packet.PacketView) { c.inner.OnPacket(conn, p) }
func (c *compositeHandler) OnClose(conn handler.Connection, err error)           { c.outer.OnClose(conn, err) }
func (c *compositeHandler) OnError(conn handler.Connection, err error) { c.inner.OnError(conn, err) }

// boundAddr returns the bound listening address, or nil before Listen
// completes. It is a test-only seam (unexported).
func (r *Reactor) boundAddr() net.Addr {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ln == nil {
		return nil
	}
	return r.ln.Addr
}
