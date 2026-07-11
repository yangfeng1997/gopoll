//go:build linux && amd64

package codec

import (
	"encoding/binary"
	"testing"

	neterr "gopoll/network/internal/errors"
)

func TestLengthFieldCodecDecode(t *testing.T) {
	c := NewLengthFieldCodec(1024, 1024)
	buf := make([]byte, 10)
	binary.BigEndian.PutUint32(buf[:4], 6)
	binary.BigEndian.PutUint16(buf[4:6], 1001)
	copy(buf[6:], []byte("ping"))

	res, err := c.Decode(buf)
	if err != nil {
		t.Fatalf("Decode error: %v", err)
	}
	if !res.Ready {
		t.Fatalf("Decode not ready")
	}
	if res.Packet.CmdID != 1001 {
		t.Fatalf("CmdID = %d, want 1001", res.Packet.CmdID)
	}
	if string(res.Packet.Payload) != "ping" {
		t.Fatalf("payload = %q, want ping", string(res.Packet.Payload))
	}
}

func TestLengthFieldCodecRejectsLargeFrame(t *testing.T) {
	c := NewLengthFieldCodec(1024, 8)
	buf := make([]byte, 4)
	binary.BigEndian.PutUint32(buf, 1024)
	_, err := c.Decode(buf)
	if err != neterr.ErrFrameTooLarge {
		t.Fatalf("err = %v, want ErrFrameTooLarge", err)
	}
}

func TestLengthFieldCodecIncompleteFrame(t *testing.T) {
	c := NewLengthFieldCodec(1024, 1024)
	buf := make([]byte, 4)
	binary.BigEndian.PutUint32(buf, 100)
	res, err := c.Decode(buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Ready {
		t.Fatalf("incomplete frame should not be ready")
	}
}

func TestLengthFieldCodecFrameLenTooSmall(t *testing.T) {
	c := NewLengthFieldCodec(1024, 1024)
	buf := make([]byte, 6)
	binary.BigEndian.PutUint32(buf[:4], 1) // frameLen < 2
	_, err := c.Decode(buf)
	if err != neterr.ErrInvalidOption {
		t.Fatalf("err = %v, want ErrInvalidOption for frameLen < 2", err)
	}
}

func TestLengthFieldCodecEncode(t *testing.T) {
	c := NewLengthFieldCodec(1024, 1024)
	out, err := c.Encode(1001, []byte("ping"))
	if err != nil {
		t.Fatalf("Encode error: %v", err)
	}
	if len(out) != 10 {
		t.Fatalf("len(out) = %d, want 10", len(out))
	}
	frameLen := binary.BigEndian.Uint32(out[:4])
	if frameLen != 6 {
		t.Fatalf("frameLen = %d, want 6", frameLen)
	}
	cmd := binary.BigEndian.Uint16(out[4:6])
	if cmd != 1001 {
		t.Fatalf("CmdID = %d, want 1001", cmd)
	}
	if string(out[6:]) != "ping" {
		t.Fatalf("payload = %q, want ping", string(out[6:]))
	}
}

func TestLengthFieldCodecEncodeTooLarge(t *testing.T) {
	c := NewLengthFieldCodec(8, 8)
	_, err := c.Encode(0, make([]byte, 100))
	if err != neterr.ErrPacketTooLarge {
		t.Fatalf("err = %v, want ErrPacketTooLarge", err)
	}
}
