//go:build linux && amd64

package pool

import "testing"

func TestBlockPoolGetReturnsEmptySliceWithExpectedCap(t *testing.T) {
	p := NewBlockPool(64)
	b := p.Get()
	if len(b) != 0 {
		t.Fatalf("len = %d, want 0", len(b))
	}
	if cap(b) != 64 {
		t.Fatalf("cap = %d, want 64", cap(b))
	}
}

func TestBlockPoolPutThenGetReuses(t *testing.T) {
	p := NewBlockPool(128)
	b := p.Get()
	b = append(b, "hello"...)
	p.Put(b)
	b2 := p.Get()
	if cap(b2) != 128 {
		t.Fatalf("cap = %d, want 128", cap(b2))
	}
	if len(b2) != 0 {
		t.Fatalf("reused len = %d, want 0 (Put must reset)", len(b2))
	}
}

func TestBlockPoolPutDropsMismatchedCapacity(t *testing.T) {
	p := NewBlockPool(64)
	// A slice with a different capacity must not be pooled.
	p.Put(make([]byte, 0, 256))
	// Drain and refill; a mismatched Put must never shrink the pool's blocks.
	for i := 0; i < 8; i++ {
		b := p.Get()
		if cap(b) != 64 {
			t.Fatalf("got cap %d, want 64 (mismatched Put leaked size)", cap(b))
		}
		p.Put(b)
	}
}
