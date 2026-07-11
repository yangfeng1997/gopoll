//go:build linux && amd64

package buffer

import "gopoll/network/pool"

// OutboundBuffer 是连接本地的待写字节队列，以池化固定容量的块链表形式组织。
// 每次 Append/Alloc 都填充当前块，满了则溢出到新块，因此帧序列天然产生多个块，
// 这些块可以被收集到单次 writev(2) 调用中，从而批量执行系统调用，避免
// 每帧一次。
//
// 第一个块的未读部分通过 Bytes 暴露用于单次写入回退；PendingSlices 暴露所有
// 未读部分（受 maxBytes 上限限制）用于 writev 收集
type OutboundBuffer struct {
	pool   *pool.BlockPool
	blocks [][]byte // each block: len = unread bytes, cap = pool size
	total  int
}

func NewOutbound(capacity int) OutboundBuffer {
	size := capacity
	if size <= 0 {
		size = 4096
	}
	return OutboundBuffer{pool: pool.NewBlockPool(size)}
}

func (b *OutboundBuffer) Pool() *pool.BlockPool { return b.pool }

// lastWritable 返回最后一个块切片头的指针。当链为空或最后一个块已满时，
// 分配一个新的池化块。返回的块至少有一个字节的空间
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

// Append 将 p 拷贝到块链中，必要时溢出到新块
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

// Bytes 返回第一个块的未读部分用于单次写入回退。它不会跨块拼接；
// 使用 PendingSlices 收集所有待处理字节
func (b *OutboundBuffer) Bytes() []byte {
	for i := 0; i < len(b.blocks); i++ {
		if len(b.blocks[i]) > 0 {
			return b.blocks[i]
		}
	}
	return nil
}

// Consume 从链前端丢弃 n 字节，将任何变空的块完全释放回池中。n 大于待处理
// 长度时消费所有内容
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
	// 当已消费前缀过大时压缩头部底层数组，避免长时间突发流量导致切片头
	// 无限制增长
	if len(b.blocks) == 0 {
		b.blocks = b.blocks[:0:0]
	} else if cap(b.blocks) > 4*len(b.blocks) {
		compacted := make([][]byte, len(b.blocks))
		copy(compacted, b.blocks)
		b.blocks = compacted
	}
}

// PendingSlices 返回链中最多 maxBytes 的未读字节，以独立切片形式返回
// （每个非空块一个切片），受 maxBytes 上限限制。返回的切片是缓冲区块
// 的别名，仅在下一次变更（Append/Alloc/Consume）之前有效。
// 非正数 maxBytes 表示无限制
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

// Reset 丢弃所有待处理字节并将块归还池中
func (b *OutboundBuffer) Reset() {
	for i := range b.blocks {
		b.pool.Put(b.blocks[i])
		b.blocks[i] = nil
	}
	b.blocks = b.blocks[:0:0]
	b.total = 0
}

// Writer 是一个直接写入句柄，在缓冲区中分配空间，使调用方可以直接编码写入
// 而无需临时 []byte。Alloc 返回指向当前块的切片（必要时扩展链）；
// Flush 报告自 Writer 创建以来追加的字节数
type Writer struct {
	out  *OutboundBuffer
	mark int
}

func (b *OutboundBuffer) Writer() Writer {
	return Writer{out: b, mark: b.total}
}

// Alloc 返回长度为 n 的可写切片，该切片是缓冲区的别名。n 必须 <= 池块大小
// 才能走原地快速路径；更大的分配会回退到独立缓冲区（不池化）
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

// Flush 报告自本 Writer 创建以来追加的字节数
func (w Writer) Flush() int {
	return w.out.total - w.mark
}
