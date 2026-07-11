//go:build linux && amd64

package codec

import (
	"encoding/binary"

	neterr "gopoll/network/internal/errors"
	"gopoll/network/packet"
)

const lengthFieldHeaderSize = 6

// LengthFieldCodec 实现简单的 4 字节大端长度前缀 + 2 字节命令 ID +
// 变长有效载荷。它强制实施两个独立限制：maxPacketSize 保护完整编码
// 信封（4+frameLen），maxFrameSize 保护解码后的帧长度字段值
type LengthFieldCodec struct {
	maxPacketSize int
	maxFrameSize  int
}

func NewLengthFieldCodec(maxPacketSize, maxFrameSize int) *LengthFieldCodec {
	return &LengthFieldCodec{maxPacketSize: maxPacketSize, maxFrameSize: maxFrameSize}
}

func (c *LengthFieldCodec) Decode(in []byte) (DecodeResult, error) {
	if len(in) < 4 {
		return DecodeResult{}, nil
	}
	frameLen := int(binary.BigEndian.Uint32(in[:4]))
	if frameLen < 2 {
		return DecodeResult{}, neterr.ErrInvalidOption
	}
	if frameLen > c.maxFrameSize {
		return DecodeResult{}, neterr.ErrFrameTooLarge
	}
	total := 4 + frameLen
	if len(in) < total {
		return DecodeResult{}, nil
	}
	cmd := packet.CmdID(binary.BigEndian.Uint16(in[4:6]))
	return DecodeResult{
		Ready:    true,
		Consumed: total,
		Packet: packet.PacketView{
			CmdID:   cmd,
			Header:  in[:lengthFieldHeaderSize],
			Payload: in[lengthFieldHeaderSize:total],
		},
	}, nil
}

func (c *LengthFieldCodec) Encode(cmd packet.CmdID, payload []byte) ([]byte, error) {
	frameLen := 2 + len(payload)
	if frameLen > c.maxPacketSize {
		return nil, neterr.ErrPacketTooLarge
	}
	out := make([]byte, 4+frameLen)
	binary.BigEndian.PutUint32(out[:4], uint32(frameLen))
	binary.BigEndian.PutUint16(out[4:6], uint16(cmd))
	copy(out[6:], payload)
	return out, nil
}

// EncodedLen 返回 4（长度前缀）+ 2（cmd）+ payloadLen
func (c *LengthFieldCodec) EncodedLen(payloadLen int) int {
	return 4 + 2 + payloadLen
}

// EncodeInto 将长度前缀、命令 ID 和有效载荷直接写入 w 的底层存储，
// 返回编码后的长度。仅在 w 需要扩容到新的（非池化）块时才分配
func (c *LengthFieldCodec) EncodeInto(w FrameWriter, cmd packet.CmdID, payload []byte) (int, error) {
	frameLen := 2 + len(payload)
	if frameLen > c.maxPacketSize {
		return 0, neterr.ErrPacketTooLarge
	}
	total := 4 + frameLen
	buf := w.Alloc(total)
	binary.BigEndian.PutUint32(buf[:4], uint32(frameLen))
	binary.BigEndian.PutUint16(buf[4:6], uint16(cmd))
	copy(buf[6:], payload)
	return total, nil
}

// EncodeTo 编码到 *dst 中，首次扩容后即可在后续调用中复用。
// 返回值 int 是编码后的长度（始终 >= 6）。与 EncodeInto 不同，
// 这是接收 *[]byte 的具体方法，无接口装箱，因此是每个连接临时缓冲区
// 的零分配快速路径
func (c *LengthFieldCodec) EncodeTo(dst *[]byte, cmd packet.CmdID, payload []byte) int {
	frameLen := 2 + len(payload)
	if frameLen > c.maxPacketSize {
		return 0
	}
	total := 4 + frameLen
	if cap(*dst) < total {
		*dst = make([]byte, total)
	} else {
		*dst = (*dst)[:total]
	}
	buf := *dst
	binary.BigEndian.PutUint32(buf[:4], uint32(frameLen))
	binary.BigEndian.PutUint16(buf[4:6], uint16(cmd))
	copy(buf[6:], payload)
	return total
}
