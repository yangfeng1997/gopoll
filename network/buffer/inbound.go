//go:build linux && amd64

package buffer

// InboundBuffer is a connection-local read buffer that accumulates bytes from
// the kernel and exposes a contiguous view for the codec. It uses a single
// backing array with a read cursor: Consume advances the cursor in O(1) and
// does NOT memmove the tail forward (eliminating the O(n²) cost that arises
// when many small sticky packets are decoded in place). Compaction happens
// lazily inside Append, only when the tail runs out of room, so the common
// decode-consume cycle stays copy-free.
type InboundBuffer struct {
	buf  []byte
	roff int
}

func NewInboundBuffer(capacity int) InboundBuffer {
	if capacity < 0 {
		capacity = 0
	}
	return InboundBuffer{buf: make([]byte, 0, capacity)}
}

// Append copies p into the buffer. If the backing array cannot hold the new
// bytes but a compact would free enough space, the consumed prefix is memmoved
// to the front first; otherwise the array grows.
func (b *InboundBuffer) Append(p []byte) {
	if len(p) == 0 {
		return
	}
	if len(b.buf)+len(p) > cap(b.buf) && b.roff > 0 {
		b.compact()
	}
	b.buf = append(b.buf, p...)
}

// Bytes returns the unread bytes as a contiguous slice that aliases the
// internal backing array. The slice is only valid until the next Append or
// Consume.
func (b *InboundBuffer) Bytes() []byte {
	return b.buf[b.roff:]
}

// Consume advances the read cursor by n bytes without copying the remaining
// tail. When the whole buffer is consumed the backing array is reset to len 0
// (capacity is retained for reuse). n larger than the unread length consumes
// everything.
func (b *InboundBuffer) Consume(n int) {
	if n <= 0 {
		return
	}
	avail := len(b.buf) - b.roff
	if n >= avail {
		b.buf = b.buf[:0]
		b.roff = 0
		return
	}
	b.roff += n
}

// compact memmoves the unread tail to the front of the backing array and drops
// the consumed prefix, reclaiming space without reallocating.
func (b *InboundBuffer) compact() {
	if b.roff == 0 {
		return
	}
	unread := len(b.buf) - b.roff
	copy(b.buf, b.buf[b.roff:])
	b.buf = b.buf[:unread]
	b.roff = 0
}

// Cap returns the backing array capacity (for diagnostics/tests).
func (b *InboundBuffer) Cap() int { return cap(b.buf) }
