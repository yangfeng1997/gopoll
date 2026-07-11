//go:build linux && amd64

package handler

import (
	"time"

	"gopoll/network/connection"
	"gopoll/network/packet"
)

// Connection is the per-connection surface a Handler may use to write back to
// the peer or close the connection. It is the public, cross-goroutine-safe
// view of a connection; concrete implementations route mutations through the
// owning EventLoop (Submit) so that handler code never has to reason about
// caller goroutine identity.
type Connection interface {
	ID() connection.ID
	Generation() connection.Generation
	Role() connection.Role
	PendingBytes() int
	// WritePacket encodes cmd+payload via the connection's codec and writes the
	// full frame to the peer. It is safe to call from any goroutine, including
	// from within OnPacket running on the owning loop. Implementations must
	// serialize concurrent writes so frames are never interleaved.
	WritePacket(cmd packet.CmdID, payload []byte) error
	// WriteDirect writes a frame inline, without submitting a task to the
	// owning loop. It is only safe to call from within an OnPacket handler (the
	// owning loop goroutine, during dispatch); for cross-goroutine writes, use
	// WritePacket. WriteDirect performs no payload copy — the caller must ensure
	// the payload is valid for the duration of the call (it is consumed before
	// WriteDirect returns).
	WriteDirect(cmd packet.CmdID, payload []byte) error
	// Close shuts the connection down. It is safe to call from any goroutine
	// and must be idempotent.
	Close() error
	// DrainClose stops reading, attempts to flush pending writes within timeout,
	// then closes the connection. It is safe to call from any goroutine.
	DrainClose(timeout time.Duration) error
}

// Handler processes connection lifecycle events and decoded packets. All
// methods are invoked on the connection's owning EventLoop. OnOpen fires
// exactly once after registration succeeds; OnClose fires exactly once after
// the connection's resources are released. The PacketView passed to OnPacket
// aliases the inbound read buffer and is only valid for the duration of the
// call.
type Handler interface {
	OnOpen(Connection)
	OnPacket(Connection, packet.PacketView)
	OnClose(Connection, error)
	OnError(Connection, error)
}

// HandlerFunc is a function adapter for Handler's OnPacket event. OnOpen,
// OnClose, and OnError are no-ops, letting callers implement only the event
// they care about.
type HandlerFunc func(Connection, packet.PacketView)

// OnPacket calls f(c, p) so HandlerFunc satisfies Handler.
func (f HandlerFunc) OnPacket(c Connection, p packet.PacketView) { f(c, p) }

// OnOpen is a no-op default for HandlerFunc.
func (f HandlerFunc) OnOpen(Connection) {}

// OnClose is a no-op default for HandlerFunc.
func (f HandlerFunc) OnClose(Connection, error) {}

// OnError is a no-op default for HandlerFunc.
func (f HandlerFunc) OnError(Connection, error) {}
