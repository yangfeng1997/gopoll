//go:build linux && amd64

package connstate

import (
	"sync"
	"sync/atomic"

	"gopoll/network/connection"
	neterr "gopoll/network/internal/errors"
)

// ConnRouter submits a connection command to its owning EventLoop. The loop
// validates id and generation before invoking task.
type ConnRouter func(loopID uint64, id connection.ID, generation connection.Generation, task func(*State)) error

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

func submitConn(loopID uint64, id connection.ID, generation connection.Generation, task func(*State)) error {
	router := globalRouter.Load()
	if router == nil {
		return neterr.ErrClosed
	}
	return (*router)(loopID, id, generation, task)
}

type pendingKey struct {
	loopID uint64
	id     connection.ID
}

var pendingCounters sync.Map

func storePending(loopID uint64, id connection.ID, pending *atomic.Int64) {
	pendingCounters.Store(pendingKey{loopID: loopID, id: id}, pending)
}

func loadPending(loopID uint64, id connection.ID) *atomic.Int64 {
	value, ok := pendingCounters.Load(pendingKey{loopID: loopID, id: id})
	if !ok {
		return nil
	}
	return value.(*atomic.Int64)
}

func deletePending(loopID uint64, id connection.ID, pending *atomic.Int64) {
	key := pendingKey{loopID: loopID, id: id}
	if value, ok := pendingCounters.Load(key); ok && value == pending {
		pendingCounters.Delete(key)
	}
}
