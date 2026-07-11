//go:build linux && amd64

package timer

import "testing"

func TestTimingWheelFiresAfterTicks(t *testing.T) {
	w := NewTimingWheel(8)
	fired := false
	w.After(3, func() { fired = true })
	w.Advance()
	w.Advance()
	if fired {
		t.Fatalf("timer fired too early")
	}
	w.Advance()
	if !fired {
		t.Fatalf("timer did not fire")
	}
}

func TestTimingWheelCancel(t *testing.T) {
	w := NewTimingWheel(8)
	fired := false
	e := w.After(1, func() { fired = true })
	w.Cancel(e)
	w.Advance()
	if fired {
		t.Fatalf("cancelled timer fired")
	}
}

func TestTimingWheelDelayZero(t *testing.T) {
	w := NewTimingWheel(8)
	fired := false
	w.After(0, func() { fired = true })
	w.Advance()
	if !fired {
		t.Fatalf("delay 0 timer did not fire on next tick")
	}
}

func TestTimingWheelDefaultSize(t *testing.T) {
	w := NewTimingWheel(0)
	if w.size != 1024 {
		t.Fatalf("size = %d, want 1024 for size<=0", w.size)
	}
}

func TestTimingWheelNegativeSize(t *testing.T) {
	w := NewTimingWheel(-5)
	if w.size != 1024 {
		t.Fatalf("size = %d, want 1024 for negative size", w.size)
	}
}

func TestTimingWheelLargeDelay(t *testing.T) {
	w := NewTimingWheel(8)
	fired := false
	w.After(20, func() { fired = true })
	// After 8 ticks (one full wheel rotation) the timer should NOT fire
	for i := 0; i < 8; i++ {
		w.Advance()
	}
	if fired {
		t.Fatalf("timer with delay 20 fired too early (within first wheel rotation)")
	}
	// After 20 total ticks it should fire
	for i := 8; i < 20; i++ {
		w.Advance()
	}
	if !fired {
		t.Fatalf("timer with delay 20 did not fire after 20 ticks")
	}
}

func TestTimingWheelNowTick(t *testing.T) {
	w := NewTimingWheel(8)
	if w.NowTick() != 0 {
		t.Fatalf("NowTick = %d, want 0", w.NowTick())
	}
	w.Advance()
	if w.NowTick() != 1 {
		t.Fatalf("NowTick = %d, want 1", w.NowTick())
	}
	w.Advance()
	w.Advance()
	if w.NowTick() != 3 {
		t.Fatalf("NowTick = %d, want 3", w.NowTick())
	}
}

func TestTimingWheelMultipleTimers(t *testing.T) {
	w := NewTimingWheel(8)
	count := 0
	w.After(2, func() { count++ })
	w.After(2, func() { count++ })
	w.After(4, func() { count++ })
	w.Advance()
	if count != 0 {
		t.Fatalf("count = %d, want 0 after 1 tick", count)
	}
	w.Advance()
	if count != 2 {
		t.Fatalf("count = %d, want 2 after 2 ticks", count)
	}
	w.Advance()
	w.Advance()
	if count != 3 {
		t.Fatalf("count = %d, want 3 after 4 ticks", count)
	}
}

func TestTimingWheelNilCallback(t *testing.T) {
	w := NewTimingWheel(8)
	// Should not panic with nil callback
	e := w.After(1, nil)
	w.Advance()
	// Entry should still be manageable
	if e == nil {
		t.Fatal("entry should not be nil")
	}
}

func TestTimingWheelCancelNilEntry(t *testing.T) {
	w := NewTimingWheel(8)
	// Should not panic
	w.Cancel(nil)
}

// TestTimingWheelCallbackSchedulesSameBucketNoCorrupt guards against a
// reentrancy bug where Advance emptied a bucket via `bucket[:0]` (reusing the
// backing array) before ranging over it. A callback that schedules a new
// timer landing in the same bucket index (via After during Advance) would
// then silently overwrite not-yet-visited entries in that same backing
// array, losing or corrupting them. Advance must fully detach the bucket
// (`w.slots[idx] = nil`) so in-callback scheduling can never alias entries
// still pending in the current sweep.
func TestTimingWheelCallbackSchedulesSameBucketNoCorrupt(t *testing.T) {
	w := NewTimingWheel(4)
	counts := map[string]int{}

	// a's callback reschedules two more entries (e, f) with the same delay,
	// so they land back in the same bucket index (deadline % size == 0) that
	// is still being swept by the current Advance call. b, c, d occupy the
	// bucket slots after a and must still fire exactly once despite a's
	// in-callback scheduling.
	w.After(4, func() {
		counts["a"]++
		w.After(4, func() { counts["e"]++ })
		w.After(4, func() { counts["f"]++ })
	})
	w.After(4, func() { counts["b"]++ })
	w.After(4, func() { counts["c"]++ })
	w.After(4, func() { counts["d"]++ })

	for i := 0; i < 4; i++ {
		w.Advance()
	}
	for _, name := range []string{"a", "b", "c", "d"} {
		if counts[name] != 1 {
			t.Fatalf("counts[%s] = %d, want 1 after first rotation (same-bucket reentrant scheduling must not lose or duplicate entries)", name, counts[name])
		}
	}
	if counts["e"] != 0 || counts["f"] != 0 {
		t.Fatalf("rescheduled entries fired early: e=%d f=%d", counts["e"], counts["f"])
	}

	for i := 0; i < 4; i++ {
		w.Advance()
	}
	if counts["e"] != 1 || counts["f"] != 1 {
		t.Fatalf("counts e=%d f=%d, want 1 each after second rotation", counts["e"], counts["f"])
	}
	for _, name := range []string{"a", "b", "c", "d"} {
		if counts[name] != 1 {
			t.Fatalf("counts[%s] = %d, want still 1 (no duplicate firing)", name, counts[name])
		}
	}
}
