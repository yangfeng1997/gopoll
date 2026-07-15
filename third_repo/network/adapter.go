package network

import (
	"context"
	"net"
)

// ConnIO 是 adapter 提供给核心的每连接字节 IO 句柄，是 Reader/Writer 之外
// 唯一需要 adapter 实现的连接级接口。核心的 session 只通过 ConnIO 与具体
// 后端（gnet/netpoll/...）交互，从不直接依赖后端类型。
type ConnIO interface {
	Reader
	Writer

	// Close 关闭底层连接。幂等。
	Close() error

	// AsyncWrite 将 p 提交给连接所属的事件循环异步写出，从而使跨 goroutine
	// 的 Conn.Send 得以安全实现。p 必须是调用方独占、不再被外部修改的缓冲区
	// （核心在提交前已完成编码拷贝），adapter 返回后即可自由处置/回收它。
	AsyncWrite(p []byte) error

	RemoteAddr() net.Addr
	LocalAddr() net.Addr

	// Pending 返回已缓冲但未发送到 socket 的出站字节数。
	Pending() int
}

// Delegate 是核心向 adapter 暴露的回调目标，Server 与 Client 的核心实现
// 均满足本接口。adapter 在连接建立/拨号成功后调用 NewConn 换取核心 Conn，
// 并在收到数据/连接关闭时驱动 Dispatch、调用 Handler 对应回调。
type Delegate interface {
	// Codec 返回本次会话使用的帧编解码器。
	Codec() Codec
	// Handler 返回业务回调集合。
	Handler() Handler
	// NewConn 在一个新连接的字节 IO 就绪后，由 adapter 调用一次，
	// 返回的 Conn 即代表该连接、可用于后续 Dispatch 与业务交互。
	NewConn(io ConnIO) Conn
}

// ServerAdapter 是可插拔的服务端后端实现（如 gnetadapter.serverAdapter）。
type ServerAdapter interface {
	// Serve 阻塞运行事件循环直至 ctx 被取消或发生致命错误。
	Serve(ctx context.Context) error
	// Shutdown 优雅关闭：停止接受新连接并等待既有连接处理完毕或超时。
	Shutdown(ctx context.Context) error
	// Count 返回当前活跃连接数。
	Count() int
}

// ServerAdapterFactory 由具体后端包提供，用于在给定配置与 Delegate 下
// 构造一个 ServerAdapter 实例。
type ServerAdapterFactory func(cfg ServerConfig, d Delegate) (ServerAdapter, error)

// ClientAdapter 是可插拔的客户端后端实现（如 gnetadapter.clientAdapter）。
// 一个 ClientAdapter 实例可拨出多个连接，与任意 Server（同协议）通信。
type ClientAdapter interface {
	// Start 启动客户端事件循环，须在 Dial 前调用。
	Start(ctx context.Context) error
	// Stop 停止客户端事件循环，关闭其下所有连接。
	Stop(ctx context.Context) error
	// Dial 拨号连接远端地址，成功后返回核心 Conn。
	Dial(ctx context.Context, network, address string) (Conn, error)
}

// ClientAdapterFactory 由具体后端包提供，用于在给定配置与 Delegate 下
// 构造一个 ClientAdapter 实例。
type ClientAdapterFactory func(cfg ClientConfig, d Delegate) (ClientAdapter, error)
