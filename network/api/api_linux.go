//go:build linux && amd64

// Package api is the stable public facade for the gopoll network library. It
// exposes a small, versioned surface (NewModule, Listen, Dial, Shutdown, Wait)
// backed by the NetworkModule lifecycle container, so applications do not
// depend on the internal reactor/eventloop/connstate packages directly.
package api

import (
	"net"
	"time"

	"gopoll/network/handler"
	"gopoll/network/module"
	"gopoll/network/option"
)

// Module is the handle returned by NewModule. It owns the reactor and drives
// the connection lifecycle.
type Module struct {
	m *module.NetworkModule
}

// NewModule constructs a NetworkModule from the given options and handler. The
// module must be started via Listen before serving traffic.
func NewModule(opt option.NetworkOption, h handler.Handler) (*Module, error) {
	m := module.New(opt, h)
	if err := m.Init(); err != nil {
		return nil, err
	}
	return &Module{m: m}, nil
}

// Listen starts the listener and acceptor, transitioning the module to running.
// Returns the bound address.
func (m *Module) Listen() (net.Addr, error) {
	return m.m.AfterInit()
}

// Dial initiates an outbound connection; onConnect receives the established
// connection or an error from the owning loop.
func (m *Module) Dial(network, address string, h handler.Handler, timeout time.Duration, onConnect func(handler.Connection, error)) error {
	return m.m.Dial(network, address, h, timeout, onConnect)
}

// GracefulShutdown stops accepting new connections and drains existing ones
// before release. Non-blocking; call Wait to block for completion.
func (m *Module) GracefulShutdown() error {
	return m.m.BeforeShutdown()
}

// Shutdown releases all resources immediately. Idempotent and non-blocking.
func (m *Module) Shutdown() error {
	return m.m.Shutdown()
}

// Wait blocks until shutdown completes and returns the aggregate error.
func (m *Module) Wait() error {
	return m.m.Wait()
}
