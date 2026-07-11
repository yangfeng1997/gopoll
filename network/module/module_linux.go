//go:build linux && amd64

// Package module provides the NetworkModule lifecycle container that owns a
// Reactor and drives it through Init/AfterInit/BeforeShutdown/Shutdown. It is
// the integration point for an external application lifecycle owner; the
// public stable API lives in package gopoll/network/api.
package module

import (
	"fmt"
	"net"
	"sync"
	"time"

	"gopoll/network/handler"
	neterr "gopoll/network/internal/errors"
	"gopoll/network/option"
	"gopoll/network/reactor"
)

// State describes the NetworkModule lifecycle state.
type State uint8

const (
	StateNew State = iota
	StateInited
	StateRunning
	StateDraining
	StateShutdown
)

// NetworkModule owns a Reactor and drives it through a deterministic
// lifecycle. It is safe for the application lifecycle owner to call the
// lifecycle methods from a single goroutine; Shutdown/Wait are also safe to
// call concurrently as a reentrant shutdown trigger from within a handler.
type NetworkModule struct {
	opt     option.NetworkOption
	handler handler.Handler

	mu    sync.Mutex
	state State
	r     *reactor.Reactor
	addr  net.Addr
}

// New constructs a NetworkModule. The option is normalized; the handler drives
// all connection events. Listen/Init must be called before the module serves.
func New(opt option.NetworkOption, h handler.Handler) *NetworkModule {
	return &NetworkModule{opt: opt, handler: h}
}

// Init validates configuration and constructs the Reactor without starting it.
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

// AfterInit starts listening and accepting. It transitions the module to
// Running and returns the bound address.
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

// BeforeShutdown stops accepting new connections and begins draining existing
// ones. It is non-blocking; call Shutdown to release resources.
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

// Shutdown releases all resources. It is idempotent and non-blocking; call Wait
// to block for completion. Safe to call from within a handler (reentrant).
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

// Wait blocks until shutdown completes and returns the aggregate reactor error.
func (m *NetworkModule) Wait() error {
	m.mu.Lock()
	r := m.r
	m.mu.Unlock()
	if r == nil {
		return nil
	}
	return r.Wait()
}

// Dial initiates an outbound connection; see Reactor.Dial.
func (m *NetworkModule) Dial(network, address string, h handler.Handler, timeout time.Duration, onConnect func(handler.Connection, error)) error {
	m.mu.Lock()
	r := m.r
	m.mu.Unlock()
	if r == nil {
		return fmt.Errorf("%w: module not running", neterr.ErrClosed)
	}
	return r.Dial(network, address, h, timeout, onConnect)
}

// Addr returns the bound listening address, or nil before AfterInit.
func (m *NetworkModule) Addr() net.Addr {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.addr
}

// State returns the current lifecycle state.
func (m *NetworkModule) State() State {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.state
}
