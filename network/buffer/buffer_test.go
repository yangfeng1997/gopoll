//go:build linux && amd64

package buffer

import (
	"bytes"
	"testing"
)

func TestInboundAppendAndBytes(t *testing.T) {
	b := NewInboundBuffer(16)
	b.Append([]byte("hello"))
	if string(b.Bytes()) != "hello" {
		t.Fatalf("bytes = %q, want hello", string(b.Bytes()))
	}
}

func TestInboundAppendMultiple(t *testing.T) {
	b := NewInboundBuffer(16)
	b.Append([]byte("abc"))
	b.Append([]byte("def"))
	if string(b.Bytes()) != "abcdef" {
		t.Fatalf("bytes = %q, want abcdef", string(b.Bytes()))
	}
}

func TestInboundConsume(t *testing.T) {
	b := NewInboundBuffer(16)
	b.Append([]byte("abcdef"))
	b.Consume(2)
	if string(b.Bytes()) != "cdef" {
		t.Fatalf("bytes = %q, want cdef", string(b.Bytes()))
	}
}

func TestInboundConsumeAll(t *testing.T) {
	b := NewInboundBuffer(16)
	b.Append([]byte("abcdef"))
	b.Consume(10)
	if string(b.Bytes()) != "" {
		t.Fatalf("bytes = %q, want empty after consuming all", string(b.Bytes()))
	}
}

func TestInboundConsumeZero(t *testing.T) {
	b := NewInboundBuffer(16)
	b.Append([]byte("abcdef"))
	b.Consume(0)
	if string(b.Bytes()) != "abcdef" {
		t.Fatalf("bytes = %q, want abcdef after consuming zero", string(b.Bytes()))
	}
}

// TestInboundConsumeNoMemmove asserts that Consume only advances the read
// cursor and does NOT memmove the remaining tail. Before the cursor-based
// rewrite, every Consume copied the tail forward, making the decode-consume
// loop on a stream of sticky small frames O(n²).
func TestInboundConsumeNoMemmove(t *testing.T) {
	b := NewInboundBuffer(64)
	b.Append([]byte("abcdef"))
	before := b.Bytes()
	// Capture the address of the first remaining byte.
	beforePtr := &before[2]
	b.Consume(2)
	after := b.Bytes()
	if string(after) != "cdef" {
		t.Fatalf("after = %q, want cdef", string(after))
	}
	afterPtr := &after[0]
	if beforePtr != afterPtr {
		t.Fatalf("Consume memmoved the tail: before=%p after=%p (same byte must stay in place)", beforePtr, afterPtr)
	}
}

func TestInboundConsumeAcrossMultipleAppendsCompactsLazily(t *testing.T) {
	b := NewInboundBuffer(8)
	b.Append([]byte("abcd"))
	b.Consume(4)
	b.Append([]byte("efgh"))
	if string(b.Bytes()) != "efgh" {
		t.Fatalf("bytes = %q, want efgh", string(b.Bytes()))
	}
	if b.roff != 0 {
		t.Fatalf("roff = %d, want 0 after lazy compact in Append", b.roff)
	}
}

func TestOutboundAppendAndConsume(t *testing.T) {
	b := NewOutboundBuffer(16)
	b.Append([]byte("hello"))
	if string(b.Bytes()) != "hello" {
		t.Fatalf("bytes = %q, want hello", string(b.Bytes()))
	}
	b.Consume(2)
	if string(b.Bytes()) != "llo" {
		t.Fatalf("bytes = %q, want llo", string(b.Bytes()))
	}
}

func TestOutboundLenAndEmpty(t *testing.T) {
	b := NewOutboundBuffer(16)
	if !b.Empty() {
		t.Fatalf("new buffer should be empty")
	}
	if b.Len() != 0 {
		t.Fatalf("Len = %d, want 0", b.Len())
	}
	b.Append([]byte("data"))
	if b.Empty() {
		t.Fatalf("buffer should not be empty after Append")
	}
	if b.Len() != 4 {
		t.Fatalf("Len = %d, want 4", b.Len())
	}
}

func TestOutboundWriterAllocFlush(t *testing.T) {
	b := NewOutboundBuffer(16)
	w := b.Writer()
	p := w.Alloc(4)
	copy(p, "ping")
	if n := w.Flush(); n != 4 {
		t.Fatalf("Flush = %d, want 4", n)
	}
	if string(b.Bytes()) != "ping" {
		t.Fatalf("bytes = %q, want ping", string(b.Bytes()))
	}
}

func TestOutboundWriterMultipleAllocs(t *testing.T) {
	b := NewOutboundBuffer(32)
	w := b.Writer()
	p1 := w.Alloc(3)
	copy(p1, "abc")
	p2 := w.Alloc(3)
	copy(p2, "def")
	if n := w.Flush(); n != 6 {
		t.Fatalf("Flush = %d, want 6", n)
	}
	if b.Len() != 6 {
		t.Fatalf("Len = %d, want 6", b.Len())
	}
	// Each Alloc fits within a single block, so both land in block 0.
	if got := b.Bytes(); string(got) != "abcdef" {
		t.Fatalf("block 0 = %q, want abcdef", string(got))
	}
}

func TestOutboundConsumeZero(t *testing.T) {
	b := NewOutboundBuffer(16)
	b.Append([]byte("data"))
	b.Consume(0)
	if string(b.Bytes()) != "data" {
		t.Fatalf("bytes = %q, want data after consuming zero", string(b.Bytes()))
	}
}

// TestOutboundPendingSlicesGathersAcrossBlocks asserts that PendingSlices
// returns one slice per non-empty block so a single writev(2) can drain the
// whole chain.
func TestOutboundPendingSlicesGathersAcrossBlocks(t *testing.T) {
	b := NewOutboundBuffer(4) // small blocks force spilling
	b.Append([]byte("AAAA"))
	b.Append([]byte("BBBB"))
	b.Append([]byte("CC"))
	slices := b.PendingSlices(0)
	if len(slices) != 3 {
		t.Fatalf("slices = %d, want 3 (one per block)", len(slices))
	}
	var all []byte
	for _, s := range slices {
		all = append(all, s...)
	}
	if string(all) != "AAAABBBBCC" {
		t.Fatalf("gathered = %q, want AAAABBBBCC", string(all))
	}
	// Capping at maxBytes truncates across the block boundary.
	slices = b.PendingSlices(5)
	all = nil
	for _, s := range slices {
		all = append(all, s...)
	}
	if string(all) != "AAAAB" {
		t.Fatalf("capped gathered = %q, want AAAAB", string(all))
	}
}

// TestOutboundConsumeSpansBlockBoundary asserts that consuming a partial
// amount across a block boundary releases fully-consumed blocks to the pool
// and keeps the remainder.
func TestOutboundConsumeSpansBlockBoundary(t *testing.T) {
	b := NewOutboundBuffer(4)
	b.Append([]byte("AAAA"))
	b.Append([]byte("BBBB"))
	b.Consume(5) // drops all of block 0 + 1 byte of block 1
	if b.Len() != 3 {
		t.Fatalf("Len = %d, want 3", b.Len())
	}
	if got := b.Bytes(); string(got) != "BBB" {
		t.Fatalf("remaining = %q, want BBB", string(got))
	}
}

// TestOutboundWritevBatch verifies that a multi-block outbound buffer can be
// fully drained via PendingSlices + a single concatenated write, standing in
// for writev(2) batching.
func TestOutboundWritevBatch(t *testing.T) {
	b := NewOutboundBuffer(4)
	b.Append([]byte("AA"))
	b.Append([]byte("BB"))
	b.Append([]byte("CC"))
	slices := b.PendingSlices(0)
	var sink bytes.Buffer
	var total int
	for _, s := range slices {
		sink.Write(s)
		total += len(s)
	}
	b.Consume(total)
	if !b.Empty() {
		t.Fatalf("buffer not empty after draining %d bytes", total)
	}
	if sink.String() != "AABBCC" {
		t.Fatalf("drained = %q, want AABBCC", sink.String())
	}
}
