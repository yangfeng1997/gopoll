package network

import (
	"encoding/binary"
	"fmt"
)

// Reader 是连接的入站字节源，由 adapter 实现并注入。
// 仅在连接所属的事件循环 goroutine 上调用；Peek 返回的切片是指向底层
// 缓冲区的视图，只在下一次 Peek/Skip 调用之前有效，不得跨调用持有。
type Reader interface {
	// Peek 不消费数据地返回接下来的 n 个字节；不足 n 字节时返回 ErrNeedMore。
	Peek(n int) ([]byte, error)
	// Skip 消费接下来的 n 个字节。
	Skip(n int) error
	// Len 返回当前缓冲区中可读的字节数。
	Len() int
}

// Writer 是连接的出站字节汇，由 adapter 实现并注入。
// 仅在连接所属的事件循环 goroutine上调用。
type Writer interface {
	// Write 将 p 写入出站缓冲区（可能被底层库合并/延迟发送）。
	Write(p []byte) (int, error)
	// Flush 尽力将出站缓冲区中的数据发送到 socket。
	Flush() error
}

// Codec 负责单个连接上字节流与业务帧之间的编解码，是网络库唯一可插拔的
// 协议层扩展点。默认实现为 LengthFieldCodec；业务可自定义协议（如 WebSocket
// 分帧、自定义包头）时实现本接口并通过 ServerConfig/ClientConfig.Codec 注入。
type Codec interface {
	// Decode 尝试从 r 中解码出恰好一个完整帧的 payload。
	// 数据不足以构成一帧时，返回一个满足 errors.Is(err, ErrNeedMore) 的错误，
	// 此时 r 不应被消费（或已回退到调用前的状态）。
	// 返回的 payload 是指向 r 底层缓冲区的视图，仅在本次 Dispatch 循环的
	// 当次回调内有效，业务/上层不得越过 OnPacket 调用持有该切片。
	Decode(r Reader) (payload []byte, err error)

	// Encode 将 payload 编码为一个完整帧并写入 w。
	Encode(w Writer, payload []byte) error
}

// LengthFieldCodec 是默认协议：4 字节大端长度前缀（不含前缀自身长度） + payload。
// MaxFrame 限制单帧 payload 的最大字节数，超过时 Decode 返回 ErrFrameTooLarge，
// adapter 据此关闭连接。MaxFrame<=0 时视为无限制。
type LengthFieldCodec struct {
	MaxFrame int
}

const lengthFieldSize = 4

// NewLengthFieldCodec 创建一个长度前缀 Codec，maxFrame<=0 表示不限制单帧大小。
func NewLengthFieldCodec(maxFrame int) *LengthFieldCodec {
	return &LengthFieldCodec{MaxFrame: maxFrame}
}

// DefaultCodec 返回默认长度前缀 Codec，上限 1MiB。
func DefaultCodec() Codec {
	return NewLengthFieldCodec(1 << 20)
}

// Decode 实现 Codec。
func (c *LengthFieldCodec) Decode(r Reader) ([]byte, error) {
	header, err := r.Peek(lengthFieldSize)
	if err != nil {
		return nil, err
	}
	n := int(binary.BigEndian.Uint32(header))
	if c.MaxFrame > 0 && n > c.MaxFrame {
		return nil, fmt.Errorf("%w: frame size %d exceeds max %d", ErrFrameTooLarge, n, c.MaxFrame)
	}
	payload, err := r.Peek(lengthFieldSize + n)
	if err != nil {
		return nil, err
	}
	if err := r.Skip(lengthFieldSize + n); err != nil {
		return nil, err
	}
	return payload[lengthFieldSize:], nil
}

// Encode 实现 Codec。
func (c *LengthFieldCodec) Encode(w Writer, payload []byte) error {
	if c.MaxFrame > 0 && len(payload) > c.MaxFrame {
		return fmt.Errorf("%w: frame size %d exceeds max %d", ErrFrameTooLarge, len(payload), c.MaxFrame)
	}
	var header [lengthFieldSize]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(payload)))
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := w.Write(payload); err != nil {
			return err
		}
	}
	return nil
}
