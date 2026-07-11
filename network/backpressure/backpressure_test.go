//go:build linux && amd64

package backpressure

import "testing"

func TestStateTransitions(t *testing.T) {
	bp := NewWatermark(10, 20)
	if got := bp.Check(9); got != Writable {
		t.Fatalf("Check(9) = %v, want Writable", got)
	}
	if got := bp.Check(11); got != NonWritable {
		t.Fatalf("Check(11) = %v, want NonWritable", got)
	}
	if got := bp.Check(21); got != HardLimitExceeded {
		t.Fatalf("Check(21) = %v, want HardLimitExceeded", got)
	}
}

func TestCheckBoundaryHigh(t *testing.T) {
	bp := NewWatermark(10, 20)
	// pending == high is still writable (only strictly greater crosses high).
	if got := bp.Check(10); got != Writable {
		t.Fatalf("Check(10) = %v, want Writable at high boundary", got)
	}
}

func TestCheckBoundaryHard(t *testing.T) {
	bp := NewWatermark(10, 20)
	// pending == hard is NonWritable (not strictly greater than hard).
	if got := bp.Check(20); got != NonWritable {
		t.Fatalf("Check(20) = %v, want NonWritable at hard boundary", got)
	}
	if got := bp.Check(21); got != HardLimitExceeded {
		t.Fatalf("Check(21) = %v, want HardLimitExceeded", got)
	}
}

func TestCheckDisabledWatermarks(t *testing.T) {
	// Zero high and hard disables both limits: always writable.
	bp := NewWatermark(0, 0)
	if got := bp.Check(1_000_000); got != Writable {
		t.Fatalf("Check with disabled watermarks = %v, want Writable", got)
	}
}

func TestCheckOnlyHard(t *testing.T) {
	// high disabled but hard set: only hard limit applies.
	bp := NewWatermark(0, 20)
	if got := bp.Check(19); got != Writable {
		t.Fatalf("Check(19) = %v, want Writable", got)
	}
	if got := bp.Check(21); got != HardLimitExceeded {
		t.Fatalf("Check(21) = %v, want HardLimitExceeded", got)
	}
}

func TestNewWatermarkNormalizesInverted(t *testing.T) {
	// When high>0, hard>0 and hard<high, the constructor swaps the two so that
	// High<=Hard holds, rather than panicking or returning an error.
	bp := NewWatermark(20, 10)
	if bp.High != 10 || bp.Hard != 20 {
		t.Fatalf("normalized watermark = {High:%d Hard:%d}, want {High:10 Hard:20}", bp.High, bp.Hard)
	}
	// After normalization the boundaries must behave as if configured correctly:
	// below high is writable, above hard is HardLimitExceeded.
	if got := bp.Check(9); got != Writable {
		t.Fatalf("Check(9) = %v, want Writable", got)
	}
	if got := bp.Check(11); got != NonWritable {
		t.Fatalf("Check(11) = %v, want NonWritable", got)
	}
	if got := bp.Check(21); got != HardLimitExceeded {
		t.Fatalf("Check(21) = %v, want HardLimitExceeded", got)
	}
}

func TestNewWatermarkLeavesWellFormedUnchanged(t *testing.T) {
	// A well-formed configuration is not touched.
	bp := NewWatermark(10, 20)
	if bp.High != 10 || bp.Hard != 20 {
		t.Fatalf("watermark = {High:%d Hard:%d}, want unchanged {10 20}", bp.High, bp.Hard)
	}
	// Zero thresholds are not swapped (one side disabled).
	bp2 := NewWatermark(0, 20)
	if bp2.High != 0 || bp2.Hard != 20 {
		t.Fatalf("watermark = {High:%d Hard:%d}, want {0 20}", bp2.High, bp2.Hard)
	}
}
