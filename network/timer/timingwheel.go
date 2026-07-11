//go:build linux && amd64

package timer

// Callback is the function type executed when a timer fires.
type Callback func()

// Entry represents a scheduled timer callback.
type Entry struct {
	deadline  uint64
	cb        Callback
	cancelled bool
	next      *Entry
}

// TimingWheel is an EventLoop-local timing wheel that avoids full scans
// by advancing bucket-by-bucket on each tick.
type TimingWheel struct {
	tick  uint64
	slots [][]*Entry
	size  uint64
}

// NewTimingWheel creates a timing wheel with the given number of buckets.
// If size <= 0, it defaults to 1024.
func NewTimingWheel(size int) *TimingWheel {
	if size <= 0 {
		size = 1024
	}
	return &TimingWheel{size: uint64(size), slots: make([][]*Entry, size)}
}

// After schedules cb to run after delayTicks ticks. delayTicks of 0 is
// treated as 1. Returns the Entry which can be used to cancel the timer.
func (w *TimingWheel) After(delayTicks uint64, cb Callback) *Entry {
	if delayTicks == 0 {
		delayTicks = 1
	}
	e := &Entry{deadline: w.tick + delayTicks, cb: cb}
	idx := e.deadline % w.size
	w.slots[idx] = append(w.slots[idx], e)
	return e
}

// Cancel marks the entry as cancelled. It is safe to call on a nil Entry.
func (w *TimingWheel) Cancel(e *Entry) {
	if e != nil {
		e.cancelled = true
	}
}

// Cancel marks this timer as cancelled so its callback will not fire. Safe to
// call from the owning loop. No-op on a nil receiver.
func (e *Entry) Cancel() {
	if e != nil {
		e.cancelled = true
	}
}

// Advance moves the wheel forward by one tick and fires all timers whose
// deadline has been reached. Entries whose deadline is still in the future
// are re-inserted into the appropriate bucket.
func (w *TimingWheel) Advance() {
	w.tick++
	idx := w.tick % w.size
	bucket := w.slots[idx]
	w.slots[idx] = nil
	for _, e := range bucket {
		if e.cancelled {
			continue
		}
		if e.deadline > w.tick {
			newIdx := e.deadline % w.size
			w.slots[newIdx] = append(w.slots[newIdx], e)
			continue
		}
		if e.cb != nil {
			e.cb()
		}
	}
}

// NowTick returns the current tick count.
func (w *TimingWheel) NowTick() uint64 { return w.tick }
