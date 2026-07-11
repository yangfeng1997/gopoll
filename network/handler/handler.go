//go:build linux && amd64

package handler

import (
	"time"

	"gopoll/network/connection"
	"gopoll/network/packet"
)

// Connection 是 Handler 可用于向对端回写或关闭连接的每连接接口
// 它是连接的公开的、跨 goroutine 安全的视图，具体实现将变更路由至所属 EventLoop（Submit）
// 这样 handler 代码永远不需要关心调用者 goroutine 的身份
type Connection interface {
	ID() connection.ID
	Generation() connection.Generation
	Role() connection.Role
	PendingBytes() int
	// WritePacket 通过连接编解码器将 cmd+payload 编码，并将完整帧写入对端
	// 可以从任意 goroutine 安全调用，包括在所属 loop 上运行的 OnPacket 中
	// 实现必须对并发写入进行序列化，以确保帧不会交错
	WritePacket(cmd packet.CmdID, payload []byte) error
	// WriteDirect 内联写入帧，不向所属 loop 提交任务
	// 仅在 OnPacket handler 内部（所属 loop goroutine 分发期间）调用是安全的
	// 跨 goroutine 写入请使用 WritePacket
	// WriteDirect 不会复制 payload，调用者必须确保 payload 在调用期间有效（在 WriteDirect 返回前已被消费）
	WriteDirect(cmd packet.CmdID, payload []byte) error
	// Close 关闭连接，可从任意 goroutine 安全调用，且必须是幂等的
	Close() error
	// DrainClose 停止读取，在超时时间内尝试刷新待发送数据，然后关闭连接
	// 可从任意 goroutine 安全调用
	DrainClose(timeout time.Duration) error
}

// Handler 处理连接生命周期事件和解码后的消息
// 所有方法均在连接所属的 EventLoop 上调用
// OnOpen 在注册成功后恰好触发一次，OnClose 在连接资源释放后恰好触发一次
// 传递给 OnPacket 的 PacketView 是入站读缓冲区的别名，仅在调用期间有效
type Handler interface {
	OnOpen(Connection)
	OnPacket(Connection, packet.PacketView)
	OnClose(Connection, error)
	OnError(Connection, error)
}

// HandlerFunc 是 Handler 的 OnPacket 事件的函数适配器
// OnOpen、OnClose 和 OnError 为空操作，让调用者只实现自己关心的事件
type HandlerFunc func(Connection, packet.PacketView)

// OnPacket 调用 f(c, p)，使 HandlerFunc 满足 Handler 接口
func (f HandlerFunc) OnPacket(c Connection, p packet.PacketView) { f(c, p) }

// OnOpen 是 HandlerFunc 的默认空操作
func (f HandlerFunc) OnOpen(Connection) {}

// OnClose 是 HandlerFunc 的默认空操作
func (f HandlerFunc) OnClose(Connection, error) {}

// OnError 是 HandlerFunc 的默认空操作
func (f HandlerFunc) OnError(Connection, error) {}
