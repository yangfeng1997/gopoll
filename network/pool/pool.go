//go:build linux && amd64

// Package pool reuses fixed-size byte buffers (read/write blocks) to keep
// allocations off the hot path. V1 provides a simple per-size sync.Pool; it is
// not a complete memory manager — block sizes are fixed and pooling is best
// effort (sync.Pool may be cleared by the runtime at any time).
package pool

import "sync"

// BlockPool reuses byte slices of a fixed capacity.
type BlockPool struct {
	p    sync.Pool
	size int
}

// NewBlockPool creates a pool whose blocks have capacity size.
func NewBlockPool(size int) *BlockPool {
	return &BlockPool{
		size: size,
		p: sync.Pool{
			New: func() any {
				b := make([]byte, 0, size)
				return &b
			},
		},
	}
}

// Size returns the capacity of blocks managed by this pool.
func (p *BlockPool) Size() int { return p.size }

// Get returns a byte slice with len 0 and cap Size. The caller owns the slice
// until Put returns it to the pool.
func (p *BlockPool) Get() []byte {
	bp := p.p.Get().(*[]byte)
	*bp = (*bp)[:0]
	return *bp
}

// Put returns a block to the pool. Slices whose capacity does not match the
// pool's size are dropped (they were not allocated by this pool).
func (p *BlockPool) Put(b []byte) {
	if cap(b) != p.size {
		return
	}
	bb := b[:0]
	p.p.Put(&bb)
}
