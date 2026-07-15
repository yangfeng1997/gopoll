package network

// Handler 是业务实现的回调集合，Server 与 Client 共用同一套接口。
// 除 Send/Close 等 Conn 方法允许跨 goroutine 调用外，Handler 的三个方法
// 均在该连接所属的事件循环 goroutine 上串行调用（同一连接的回调永不并发），
// 业务实现内部无需为单连接加锁。
type Handler interface {
	// OnOpen 在连接建立（服务端 accept 或客户端 dial 成功）后调用一次。
	// 返回非 nil error 表示拒绝该连接，adapter 会立即关闭它并触发 OnClose。
	OnOpen(conn Conn) error

	// OnPacket 在 Codec 解出一个完整帧后调用。payload 是指向底层读缓冲的
	// 视图切片，仅在本次调用期间有效，业务如需跨调用持有必须自行拷贝。
	// 该方法无返回值：若需要因协议错误等原因关闭连接，直接调用 conn.Close()。
	OnPacket(conn Conn, payload []byte)

	// OnClose 在连接关闭后调用一次。cause 为 nil 表示正常关闭
	// （本端主动 Close 或对端优雅关闭），非 nil 表示异常原因
	// （如读写错误、协议解码失败、对端重置连接等）。
	OnClose(conn Conn, cause error)
}

// Ticker 是可选接口，Handler 实现方可额外实现它以接收周期性 tick 回调，
// 需要在 ServerConfig/ClientConfig.Tick 设置大于 0 的间隔才会被启用。
// 与 Handler 的其他方法一样，OnTick 在事件循环 goroutine 上调用。
type Ticker interface {
	OnTick() error
}
