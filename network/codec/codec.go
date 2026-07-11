//go:build linux && amd64

package codec

import (
	"gopoll/network/packet"
)

// FrameWriter 分配可写缓冲区空间，编解码器可以在其中原地编码帧，
// 避免临时 []byte 分配。buffer.Writer 满足此接口
type FrameWriter interface {
	// Alloc 返回长度为 n 的可写切片，该切片是写入器底层存储的别名。
	// 调用方必须在所属缓冲区发生任何后续变更之前填充它
	Alloc(n int) []byte
}

type DecodeResult struct {
	Ready    bool
	Consumed int
	Packet   packet.PacketView
}

type Codec interface {
	// Decode 从 in 中最多解码一帧。如果完整帧尚未就绪，Ready 为 false。
	// Consumed 报告调用方应将入站游标推进多少字节
	Decode(in []byte) (DecodeResult, error)
	// Encode 将 cmd+payload 编码到新分配的 []byte 中。在热路径上应优先使用
	// EncodeInto 以避免分配
	Encode(cmd packet.CmdID, payload []byte) ([]byte, error)
	// EncodeInto 将 cmd+payload 直接编码到 w 中，返回编码后的长度。
	// 当 w 复用池化块时不产生分配
	EncodeInto(w FrameWriter, cmd packet.CmdID, payload []byte) (int, error)
	// EncodeTo 将 cmd+payload 编码到 *dst 中，首次扩容后即可复用。
	// 返回值 int 是编码后的长度。它是具体方法——无接口装箱——因此当
	// 调用方持有具体 Codec 值时，它是每个连接临时缓冲区的零分配快速路径
	EncodeTo(dst *[]byte, cmd packet.CmdID, payload []byte) int
	// EncodedLen 返回对于给定的有效载荷长度 EncodeInto 将写入的字节数，
	// 但不实际编码。用于编码前的大小检查（例如背压硬限制），
	// 使得拒绝时无需任何编码开销
	EncodedLen(payloadLen int) int
}
