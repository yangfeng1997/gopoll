//go:build linux && amd64

package connection

import "gopoll/network/packet"

// EventHandler 处理连接生命周期事件和解码后的消息
// 所有方法均在连接所属的 EventLoop 上调用
type EventHandler interface {
	OnOpen(Connection)
	OnPacket(Connection, packet.PacketView)
	OnClose(Connection, error)
	OnError(Connection, error)
}

// EventHandlerFunc 是 EventHandler 的 OnPacket 适配器，其余事件为空操作
type EventHandlerFunc func(Connection, packet.PacketView)

func (f EventHandlerFunc) OnPacket(c Connection, p packet.PacketView) { f(c, p) }
func (f EventHandlerFunc) OnOpen(Connection)                         {}
func (f EventHandlerFunc) OnClose(Connection, error)                 {}
func (f EventHandlerFunc) OnError(Connection, error)                 {}
