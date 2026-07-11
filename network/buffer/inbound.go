//go:build linux && amd64

package buffer

// InboundBuffer 是连接本地的读缓冲区，从内核累积字节并为编解码器提供
// 连续视图。它使用单一底层数组配合读游标：Consume 以 O(1) 推进游标，
// 不会将尾部向前 memmove（消除了在原地解码大量小粘包时产生的 O(n²) 开销）。
// 压缩仅在尾部空间不足时由 Append 惰性触发，因此常见的解码-消费循环保持
// 零拷贝
type InboundBuffer struct {
	buf  []byte
	roff int
}

func NewInbound(capacity int) InboundBuffer {
	if capacity < 0 {
		capacity = 0
	}
	return InboundBuffer{buf: make([]byte, 0, capacity)}
}

// Append 将 p 拷贝到缓冲区中。如果底层数组无法容纳新字节但压缩可以释放
// 足够空间，则先将已消费的前缀 memmove 到前端；否则数组扩容
func (b *InboundBuffer) Append(p []byte) {
	if len(p) == 0 {
		return
	}
	if len(b.buf)+len(p) > cap(b.buf) && b.roff > 0 {
		b.compact()
	}
	b.buf = append(b.buf, p...)
}

// Bytes 返回未读字节的连续切片，该切片是内部底层数组的别名。切片仅在下一次
// Append 或 Consume 之前有效
func (b *InboundBuffer) Bytes() []byte {
	return b.buf[b.roff:]
}

// Consume 将读游标推进 n 字节，不拷贝剩余尾部。当整个缓冲区被消费后，
// 底层数组的 len 重置为 0（容量保留以便复用）。n 大于未读长度时消费所有内容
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

// compact 将未读尾部 memmove 到底层数组前端并丢弃已消费前缀，在不重新分配
// 的情况下回收空间
func (b *InboundBuffer) compact() {
	if b.roff == 0 {
		return
	}
	unread := len(b.buf) - b.roff
	copy(b.buf, b.buf[b.roff:])
	b.buf = b.buf[:unread]
	b.roff = 0
}

// Cap 返回底层数组容量（用于诊断/测试）
func (b *InboundBuffer) Cap() int { return cap(b.buf) }
