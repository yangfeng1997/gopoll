//go:build linux && amd64

package conn

import (
	"sync"
	"sync/atomic"

	"gopoll/network/connection"
	neterr "gopoll/network/internal/errors"
)

// ConnRouter submits a connection command to its owning EventLoop. The loop
// validates id and generation before invoking task.
type ConnRouter func(loopID uint64, id connection.ID, generation connection.Generation, task func(*Conn)) error

var globalRouter atomic.Pointer[ConnRouter]

// SetRouter installs the process-wide connection command router. Passing nil
// clears the router.
func SetRouter(router ConnRouter) {
	if router == nil {
		globalRouter.Store(nil)
		return
	}
	r := router
	globalRouter.Store(&r)
}

func submitConn(loopID uint64, id connection.ID, generation connection.Generation, task func(*Conn)) error {
	router := globalRouter.Load()
	if router == nil {
		return neterr.ErrClosed
	}
	return (*router)(loopID, id, generation, task)
}

// activeConn holds the Conn of the connection currently being dispatched
// by the owning loop's OnPacket handler. It is set by the EventLoop before
// calling OnPacket and cleared afterward, providing a stack-like guard that
// Handle.WriteDirect uses to perform inline writes without an async submit.
var activeConn atomic.Pointer[Conn]

// SetActiveConn marks owner as being in-flight during an OnPacket dispatch.
// Call ClearActiveConn when the handler returns.
func SetActiveConn(owner *Conn) { activeConn.Store(owner) }

// ClearActiveConn clears the in-flight dispatch marker.
func ClearActiveConn() { activeConn.Store(nil) }

type connKey struct {
	loopID uint64
	id     connection.ID
}

var counters sync.Map

func storePending(loopID uint64, id connection.ID, pending *atomic.Int64) {
	counters.Store(connKey{loopID: loopID, id: id}, pending)
}

func loadPending(loopID uint64, id connection.ID) *atomic.Int64 {
	value, ok := counters.Load(connKey{loopID: loopID, id: id})
	if !ok {
		return nil
	}
	return value.(*atomic.Int64)
}

func deletePending(loopID uint64, id connection.ID, pending *atomic.Int64) {
	key := connKey{loopID: loopID, id: id}
	if value, ok := counters.Load(key); ok && value == pending {
		counters.Delete(key)
	}
}
