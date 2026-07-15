package network

import "errors"

// Dispatch 是核心与所有 adapter 共享的解码派发循环体：不断从 r 中解码出
// 完整帧并回调 h.OnPacket(conn, payload)，直到数据不足以再解出一帧为止。
//
// 何时调用 Dispatch 由 adapter 决定（"数据就绪"的触发时机因后端而异），
// 是否要求在一次调用内排空缓冲区（drain 契约）也由 adapter 自行处理——
// 例如 gnet 允许 OnTraffic 多次触发、无需强制排空；而某些后端（如 netpoll
// 的 OnRequest）要求把缓冲读空，否则内部循环会自旋。Dispatch 本身不关心
// 这一点，它只负责"能解出几帧就派发几帧"。
//
// 遇到 ErrNeedMore 视为正常收尾，返回 nil；其余解码错误（如帧过大/协议
// 错误）会原样返回，调用方应据此关闭连接并触发 OnClose。
func Dispatch(r Reader, c Codec, h Handler, conn Conn) error {
	for {
		payload, err := c.Decode(r)
		if err != nil {
			if errors.Is(err, ErrNeedMore) {
				return nil
			}
			return err
		}
		h.OnPacket(conn, payload)
	}
}
