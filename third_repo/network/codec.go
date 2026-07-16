package network

import (
	"encoding/binary"
	"fmt"
)

// Codec 负责字节流与业务帧之间的编解码，是网络库唯一可插拔的协议扩展点。
// 默认实现为 LengthFieldCodec；业务可自定义协议（如 WebSocket 分帧、
// 自定义包头）时实现本接口。
type Codec interface {
	// Decode 从 buf 解一帧。返回 payload（指向 buf 的视图，仅本次回调内
	// 有效）+ consumed（消费的字节数，调用方据此推进游标）。
	// 数据不足以构成完整帧时返回 ErrNeedMore。
	Decode(buf []byte) (payload []byte, consumed int, err error)

	// Encode 把 payload 编码为一帧，append 到 scratch。
	// scratch 是 per-conn 复用缓冲（in-loop WriteDirect）或 per-call buf
	// （off-loop Send）。append 一次拼好整帧，调用方单次 Write 写出——
	// 避免分 2 次 Write 触发底层写兴趣抖动（2-Write footgun）。
	Encode(scratch *[]byte, payload []byte) error
}

// LengthFieldCodec 是默认协议：4 字节大端长度前缀（不含前缀自身） + payload。
// MaxFrame 限制单帧 payload 最大字节数，超过返回 ErrFrameTooLarge。
type LengthFieldCodec struct {
	MaxFrame int
}

const lengthFieldSize = 4

// NewLengthFieldCodec 创建长度前缀 Codec，maxFrame<=0 不限制。
func NewLengthFieldCodec(maxFrame int) *LengthFieldCodec {
	return &LengthFieldCodec{MaxFrame: maxFrame}
}

// DefaultCodec 返回默认长度前缀 Codec，上限 1MiB。
func DefaultCodec() Codec {
	return NewLengthFieldCodec(1 << 20)
}

// Decode 实现 Codec。
func (c *LengthFieldCodec) Decode(buf []byte) ([]byte, int, error) {
	if len(buf) < lengthFieldSize {
		return nil, 0, ErrNeedMore
	}
	n := int(binary.BigEndian.Uint32(buf[:lengthFieldSize]))
	if c.MaxFrame > 0 && n > c.MaxFrame {
		return nil, 0, fmt.Errorf("%w: frame size %d exceeds max %d", ErrFrameTooLarge, n, c.MaxFrame)
	}
	total := lengthFieldSize + n
	if len(buf) < total {
		return nil, 0, ErrNeedMore
	}
	return buf[lengthFieldSize:total], total, nil
}

// Encode 实现 Codec：4B 长度头 + payload，append 到 scratch。
func (c *LengthFieldCodec) Encode(scratch *[]byte, payload []byte) error {
	if c.MaxFrame > 0 && len(payload) > c.MaxFrame {
		return fmt.Errorf("%w: frame size %d exceeds max %d", ErrFrameTooLarge, len(payload), c.MaxFrame)
	}
	var hdr [lengthFieldSize]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload)))
	*scratch = append(*scratch, hdr[:]...)
	*scratch = append(*scratch, payload...)
	return nil
}
