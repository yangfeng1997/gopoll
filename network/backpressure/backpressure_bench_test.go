//go:build linux && amd64

package backpressure

import "testing"

// BenchmarkWatermarkCheck measures the conn-level backpressure state-machine
// check on the hot write path. It must be branch-light and allocation-free.
func BenchmarkWatermarkCheck(b *testing.B) {
	w := NewWatermark(1<<20, 4<<20)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = w.Check(1 << 10)
	}
}
