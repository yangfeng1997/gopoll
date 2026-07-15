package network

import "net"

// Conn 是暴露给业务代码的连接句柄，任意 goroutine 均可安全调用其方法。
// 它是网络库对底层 adapter（gnet/netpoll/...）连接对象的唯一抽象，业务
// 代码不应，也无法感知具体使用了哪个后端。
type Conn interface {
	// ID 返回连接在其所属 Server/Client 内的唯一标识。
	ID() uint64

	RemoteAddr() net.Addr
	LocalAddr() net.Addr

	// Context/SetContext 用于挂载业务自定义数据（如玩家会话），
	// 语义等价于 context.Value 但更轻量，读写均需自行保证类型断言正确。
	Context() any
	SetContext(ctx any)

	// Send 将 payload 经 Codec 编码为一帧后，安全地提交回连接所属的事件
	// 循环写出。可从任意 goroutine 调用，包括与该连接所属事件循环并发的
	// 其他 goroutine（如向多个在线连接广播的场景）。
	//
	// 注意：Send 走 AsyncWrite 提交路径（编码到独占 buf + 提交 + 下一轮排空），
	// 即便调用方恰好就在所属事件循环上也是如此。OnPacket/OnTick 等 in-loop
	// 回调内若需就地回写，应优先用 WriteDirect（直接写 adapter 出站缓冲，
	// 零提交零分配），避免 Send 的自提交 marshal 税
	Send(payload []byte) error

	// WriteDirect 将 payload 经 Codec 编码后直接写入 adapter 的出站缓冲
	// （in-loop 非并发安全路径），并立即 Flush。
	//
	// ⚠ 纯契约 API：调用方必须保证当前就在该连接所属事件循环 goroutine 上
	// （即仅在 Handler.OnPacket/OnTick 等 in-loop 回调内调用）。off-loop
	// （广播、主线程）误调会与事件循环对 Writer 的调用竞争（UB）——
	// 跨 goroutine 写请用 Send。
	//
	// 相对 Send：跳过 AsyncWrite 自提交（eventfd+队列+下一轮排空）+ 独占
	// buf 分配，in-loop 回包场景（如 echo/respond-to-sender）显著更快
	WriteDirect(payload []byte) error

	// Close 关闭连接，触发 Handler.OnClose。可从任意 goroutine 调用，幂等。
	Close() error

	// Pending 返回当前已缓冲但尚未发送到 socket 的出站字节数，
	// 可用于业务自行实现背压（如超过阈值时降低发送速率）。
	Pending() int
}
