//go:build linux && amd64

package buffer

import "gopoll/network/pool"

// OutboundBuffer is a connection-local queue of pending write bytes laid out as
// a chain of fixed-capacity blocks backed by a pool. Each Append/Alloc fills
// the current block and spills to a fresh one, so a sequence of frames naturally
// produces multiple blocks that can be gathered into a single writev(2) call,
// batching syscalls instead of issuing one per frame.
//
// The first block's unread portion is exposed via Bytes for single-write
// fallback; PendingSlices exposes all unread portions (capped at maxBytes) for
// writev gathering.
type OutboundBuffer struct {
	pool   *pool.BlockPool
	blocks [][]byte // each block: len = unread bytes, cap = pool size
	total  int
}

func NewOutboundBuffer(capacity int) OutboundBuffer {
	size := capacity
	if size <= 0 {
		size = 4096
	}
	return OutboundBuffer{pool: pool.NewBlockPool(size)}
}

func (b *OutboundBuffer) Pool() *pool.BlockPool { return b.pool }

// lastWritable returns a pointer to the slice header of the last block,
// allocating a fresh pooled block when the chain is empty or the last block is
// full. The returned block has at least one byte of room.
func (b *OutboundBuffer) lastWritable() *[]byte {
	if len(b.blocks) == 0 {
		b.blocks = append(b.blocks, b.pool.Get())
		return &b.blocks[0]
	}
	last := &b.blocks[len(b.blocks)-1]
	if len(*last) == cap(*last) {
		b.blocks = append(b.blocks, b.pool.Get())
		last = &b.blocks[len(b.blocks)-1]
	}
	return last
}

// Append copies p into the block chain, spilling to a new block as needed.
func (b *OutboundBuffer) Append(p []byte) {
	for len(p) > 0 {
		last := b.lastWritable()
		room := cap(*last) - len(*last)
		n := copy((*last)[len(*last):len(*last)+room], p)
		*last = (*last)[:len(*last)+n]
		b.total += n
		p = p[n:]
	}
}

func (b *OutboundBuffer) Len() int     { return b.total }
func (b *OutboundBuffer) Empty() bool { return b.total == 0 }

// Bytes returns the first block's unread portion for single-write fallback. It
// does NOT concatenate across blocks; use PendingSlices to gather all pending
// bytes.
func (b *OutboundBuffer) Bytes() []byte {
	for i := 0; i < len(b.blocks); i++ {
		if len(b.blocks[i]) > 0 {
			return b.blocks[i]
		}
	}
	return nil
}

// Consume drops n bytes from the front of the chain, fully releasing any block
// that becomes empty back to the pool. n larger than the pending length
// consumes everything.
func (b *OutboundBuffer) Consume(n int) {
	if n <= 0 {
		return
	}
	for n > 0 && len(b.blocks) > 0 {
		blk := b.blocks[0]
		if n >= len(blk) {
			n -= len(blk)
			b.total -= len(blk)
			b.pool.Put(blk)
			b.blocks[0] = nil
			b.blocks = b.blocks[1:]
			continue
		}
		b.blocks[0] = blk[n:]
		b.total -= n
		n = 0
	}
	if b.total < 0 {
		b.total = 0
	}
	// Compact the header backing array when the consumed prefix has grown
	// large, avoiding unbounded slice-header growth over long-lived bursts.
	if len(b.blocks) == 0 {
		b.blocks = b.blocks[:0:0]
	} else if cap(b.blocks) > 4*len(b.blocks) {
		compacted := make([][]byte, len(b.blocks))
		copy(compacted, b.blocks)
		b.blocks = compacted
	}
}

// PendingSlices returns up to maxBytes of unread bytes across the chain as
// separate slices (one per non-empty block), capped at maxBytes. The returned
// slices alias the buffer's blocks and are valid only until the next mutation
// (Append/Alloc/Consume). A non-positive maxBytes means unlimited.
func (b *OutboundBuffer) PendingSlices(maxBytes int) [][]byte {
	if b.total == 0 {
		return nil
	}
	var out [][]byte
	remaining := maxBytes
	if remaining <= 0 {
		remaining = b.total
	}
	for i := 0; i < len(b.blocks) && remaining > 0; i++ {
		blk := b.blocks[i]
		if len(blk) == 0 {
			continue
		}
		s := blk
		if len(s) > remaining {
			s = s[:remaining]
		}
		out = append(out, s)
		remaining -= len(s)
	}
	return out
}

// Reset drops all pending bytes and returns blocks to the pool.
func (b *OutboundBuffer) Reset() {
	for i := range b.blocks {
		b.pool.Put(b.blocks[i])
		b.blocks[i] = nil
	}
	b.blocks = b.blocks[:0:0]
	b.total = 0
}

// Writer is a direct-write handle that allocates space in the buffer so callers
// can encode into it without a temporary []byte. Alloc returns a slice into the
// current block (growing the chain when needed); Flush reports how many bytes
// were appended since the Writer was created.
type Writer struct {
	out  *OutboundBuffer
	mark int
}

func (b *OutboundBuffer) Writer() Writer {
	return Writer{out: b, mark: b.total}
}

// Alloc returns a writable slice of length n that aliases the buffer. n must be
// <= the pool block size for the in-place fast path; larger allocations fall
// back to a standalone buffer (not pooled).
func (w Writer) Alloc(n int) []byte {
	if n <= 0 {
		return nil
	}
	size := w.out.pool.Size()
	if n > size {
		standalone := make([]byte, n)
		w.out.blocks = append(w.out.blocks, standalone)
		w.out.total += n
		return standalone
	}
	last := w.out.lastWritable()
	old := len(*last)
	*last = append(*last, make([]byte, n)...)
	w.out.total += n
	return (*last)[old : old+n]
}

// Flush reports the number of bytes appended since this Writer was created.
func (w Writer) Flush() int {
	return w.out.total - w.mark
}
