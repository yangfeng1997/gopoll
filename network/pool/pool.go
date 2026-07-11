//go:build linux && amd64

// Package pool 复用固定大小的字节缓冲区（读/写块），避免在热路径上分配内存。V1
// 提供基于 sync.Pool 的简单按大小池化方案；它不是一个完整的内存管理器——块大小固定，
// 池化是尽力而为的（sync.Pool 可能随时被运行时清理）
package pool

import "sync"

// BlockPool 复用固定容量的字节切片
type BlockPool struct {
	p    sync.Pool
	size int
}

// NewBlockPool 创建一个块容量为 size 的池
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

// Size 返回此池管理的块容量
func (p *BlockPool) Size() int { return p.size }

// Get 返回 len 为 0、cap 为 Size 的字节切片。调用者拥有该切片直到 Put 将其归还
// 到池中
func (p *BlockPool) Get() []byte {
	bp := p.p.Get().(*[]byte)
	*bp = (*bp)[:0]
	return *bp
}

// Put 将块归还到池中。容量与池大小不匹配的切片会被丢弃（它们不是由此池分配的）
func (p *BlockPool) Put(b []byte) {
	if cap(b) != p.size {
		return
	}
	bb := b[:0]
	p.p.Put(&bb)
}
