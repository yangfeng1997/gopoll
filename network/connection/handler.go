//go:build linux && amd64

package connection

import "gopoll/network/packet"

// Handler 处理连接生命周期事件和解码后的消息
// 所有方法均在连接所属的 EventLoop 上调用
type Handler interface {
	OnOpen(Connection)
	OnPacket(Connection, packet.PacketView)
	OnClose(Connection, error)
	OnError(Connection, error)
}

// HandlerFunc 是 Handler 的 OnPacket 适配器，其余事件为空操作
type HandlerFunc func(Connection, packet.PacketView)

func (f HandlerFunc) OnPacket(c Connection, p packet.PacketView) { f(c, p) }
func (f HandlerFunc) OnOpen(Connection)                          {}
func (f HandlerFunc) OnClose(Connection, error)                  {}
func (f HandlerFunc) OnError(Connection, error)                  {}
