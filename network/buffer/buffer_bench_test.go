//go:build linux && amd64

package buffer

import "testing"

// BenchmarkOutboundAppendConsume measures the block-chain append + consume
// cycle (one frame in, one frame drained) that frames every connection write.
func BenchmarkOutboundAppendConsume(b *testing.B) {
	buf := NewOutboundBuffer(4096)
	frame := make([]byte, 64)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf.Append(frame)
		buf.Consume(len(frame))
	}
}

// BenchmarkInboundAppendConsumeNoMemmove measures the read-cursor append +
// consume cycle that frames every read. Consume must advance the cursor only.
func BenchmarkInboundAppendConsumeNoMemmove(b *testing.B) {
	buf := NewInboundBuffer(4096)
	frame := make([]byte, 64)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf.Append(frame)
		buf.Consume(len(frame))
	}
}
