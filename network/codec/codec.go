//go:build linux && amd64

package codec

import (
	"gopoll/network/packet"
)

// FrameWriter allocates writable buffer space into which a codec may encode a
// frame in place, avoiding a temporary []byte allocation. buffer.Writer
// satisfies this interface.
type FrameWriter interface {
	// Alloc returns a writable slice of length n that aliases the writer's
	// backing store. The caller must populate it before any subsequent mutation
	// of the owning buffer.
	Alloc(n int) []byte
}

type DecodeResult struct {
	Ready    bool
	Consumed int
	Packet   packet.PacketView
}

type Codec interface {
	// Decode decodes at most one frame from in. If a full frame is not yet
	// available, Ready is false. Consumed reports how many bytes the caller
	// should advance the inbound cursor.
	Decode(in []byte) (DecodeResult, error)
	// Encode encodes cmd+payload into a newly-allocated []byte. Prefer EncodeInto
	// on hot paths to avoid the allocation.
	Encode(cmd packet.CmdID, payload []byte) ([]byte, error)
	// EncodeInto encodes cmd+payload directly into w, returning the encoded
	// length. It does not allocate when w reuses pooled blocks.
	EncodeInto(w FrameWriter, cmd packet.CmdID, payload []byte) (int, error)
	// EncodeTo encodes cmd+payload into *dst, growing dst once and reusing it
	// thereafter. The returned int is the encoded length. It is a concrete method
	// — no interface boxing — so it is the zero-alloc fast path for per-connection
	// scratch buffers when the caller holds a concrete Codec value.
	EncodeTo(dst *[]byte, cmd packet.CmdID, payload []byte) int
	// EncodedLen returns the number of bytes EncodeInto would write for the
	// given payload length, without encoding. Used for pre-encode size checks
	// (e.g. backpressure hard-limit) so a rejection avoids any work.
	EncodedLen(payloadLen int) int
}
