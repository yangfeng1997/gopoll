//go:build linux && amd64

package pool

import "testing"

// BenchmarkBlockPoolGetPut measures the pooled block get/put cycle that frames
// outbound writes. Reuse should be allocation-free on the warm path.
func BenchmarkBlockPoolGetPut(b *testing.B) {
	p := NewBlockPool(4096)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		blk := p.Get()
		blk = append(blk, make([]byte, 64)...)
		p.Put(blk)
	}
}
