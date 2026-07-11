//go:build linux && amd64

package codec

import (
	"encoding/binary"

	neterr "gopoll/network/internal/errors"
	"gopoll/network/packet"
)

const lengthFieldHeaderSize = 6

// LengthFieldCodec implements a simple 4-byte big-endian length prefix followed
// by a 2-byte command ID and variable-length payload. It enforces two
// independent limits: maxPacketSize guards the full encoded envelope (4+frameLen),
// and maxFrameSize guards the decoded frame length field value.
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

// EncodedLen returns 4 (length prefix) + 2 (cmd) + payloadLen.
func (c *LengthFieldCodec) EncodedLen(payloadLen int) int {
	return 4 + 2 + payloadLen
}

// EncodeInto writes the length prefix, command id, and payload directly into w's
// backing store, returning the encoded length. It allocates only when w must
// grow into a fresh (non-pooled) block.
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

// EncodeTo encodes into *dst, which is grown once and reused on subsequent
// calls. The returned int is the encoded length (always ≥6). Unlike EncodeInto,
// this is a concrete method receiving a *[]byte with no interface boxing, so
// it is the zero-alloc fast path for per-connection scratch buffers.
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
