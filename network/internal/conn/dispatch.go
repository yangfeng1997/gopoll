//go:build linux && amd64

package conn

import (
	"sync"
	"sync/atomic"

	"gopoll/network/connection"
	neterr "gopoll/network/internal/errors"
)

// ConnRouter 将连接命令提交到其所属的 EventLoop。loop 在调用 task 之前
// 验证 id 和 generation
type ConnRouter func(loopID uint64, id connection.ID, generation connection.Generation, task func(*Conn)) error

var globalRouter atomic.Pointer[ConnRouter]

// SetRouter 安装进程范围的连接命令路由器。传入 nil 会清除路由器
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

// activeConn 持有当前正在由所属 loop 的 OnPacket handler 分派的连接的 Conn。
// 它由 EventLoop 在调用 OnPacket 前设置，调用后清除，提供类似栈的保护，
// Handle.WriteDirect 利用它执行内联写入而无需异步提交
var activeConn atomic.Pointer[Conn]

// SetActiveConn 将 owner 标记为在 OnPacket 分派期间处于执行中状态。
// handler 返回后调用 ClearActiveConn
func SetActiveConn(owner *Conn) { activeConn.Store(owner) }

// ClearActiveConn 清除执行中分派标记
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
