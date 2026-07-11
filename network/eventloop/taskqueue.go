//go:build linux && amd64

package eventloop

import (
	"sync"
	"sync/atomic"
)

// Task is a unit of work executed by an EventLoop on its own goroutine.
type Task func()

// TaskQueue is an MPSC task queue: many goroutines may Push concurrently, while
// exactly one consumer (the owning EventLoop goroutine) calls Drain. Drain must
// not be called concurrently or reentrantly; violations panic.
//
// Push reports the empty->non-empty transition so the EventLoop can coalesce
// eventfd wakeups (only the first task that flips the queue from empty to
// non-empty needs to wake the poller; subsequent pushes while the queue is
// already non-empty are drained by the in-flight or next Wait iteration).
//
// Drain extracts up to max tasks, releases the lock, then runs the tasks
// outside the lock. Running tasks without holding the lock is required because
// a task may itself Submit new work, which would otherwise deadlock.
type TaskQueue struct {
	mu   sync.Mutex
	ring []Task
	head int
	tail int
	size int

	// batch is reusable scratch owned by the single consumer outside the lock.
	// Reusing it avoids a per-Drain allocation at steady-state batch sizes.
	batch    []Task
	draining atomic.Bool
}

// NewTaskQueue returns an empty TaskQueue.
func NewTaskQueue() *TaskQueue { return &TaskQueue{} }

// Push appends t to the queue. It returns true when the queue transitioned
// from empty to non-empty (the wakeup-coalescing signal); false otherwise.
// Callers must not pass a nil t.
func (q *TaskQueue) Push(t Task) bool {
	q.mu.Lock()
	wasEmpty := q.size == 0
	if q.size == len(q.ring) {
		newCap := len(q.ring) * 2
		if newCap < 16 {
			newCap = 16
		}
		grown := make([]Task, newCap)
		if q.size > 0 {
			first := min(q.size, len(q.ring)-q.head)
			copy(grown, q.ring[q.head:q.head+first])
			copy(grown[first:], q.ring[:q.size-first])
		}
		q.ring = grown
		q.head = 0
		q.tail = q.size
	}
	q.ring[q.tail] = t
	q.tail = (q.tail + 1) % len(q.ring)
	q.size++
	q.mu.Unlock()
	return wasEmpty
}

// Drain pops and executes up to max tasks. If max <= 0 a default of 256 is
// used. Tasks are copied out of the shared queue under the lock, then run
// outside the lock so a running task may safely Push without deadlocking. A
// task Pushed during this Drain is not visible to the current batch; it will
// be drained on the next Drain call.
//
// remaining is computed while holding the queue lock, at the same snapshot
// point that removes the batch. It reports whether that snapshot left queued
// tasks behind. A later Push to an empty queue independently reports an
// empty-to-non-empty transition and therefore requires a wakeup.
//
// A task panic propagates to the caller. The entire extracted batch has already
// been removed from the queue, so if the caller recovers, the unexecuted tail of
// that batch is discarded. Deferred cleanup releases batch references and resets
// the single-consumer guard. Production EventLoop.Run (Task 8) must not recover
// per task: a task panic is fatal to that loop, and a top-level recovery may only
// report the panic and trigger Reactor shutdown, never resume the loop.
func (q *TaskQueue) Drain(max int) (executed int, remaining bool) {
	if !q.draining.CompareAndSwap(false, true) {
		panic("eventloop: concurrent or reentrant TaskQueue.Drain")
	}
	defer q.draining.Store(false)

	if max <= 0 {
		max = 256
	}

	q.mu.Lock()
	if q.size == 0 {
		q.mu.Unlock()
		return 0, false
	}
	n := max
	if q.size < n {
		n = q.size
	}

	if cap(q.batch) < n {
		q.batch = make([]Task, n)
	} else {
		q.batch = q.batch[:n]
	}
	batch := q.batch[:n:n]

	first := min(n, len(q.ring)-q.head)
	copy(batch, q.ring[q.head:q.head+first])
	copy(batch[first:], q.ring[:n-first])
	clear(q.ring[q.head : q.head+first])
	clear(q.ring[:n-first])
	q.head = (q.head + n) % len(q.ring)
	q.size -= n
	remaining = q.size > 0
	q.mu.Unlock()

	// Release all scratch references even if a task panics. The draining guard's
	// defer likewise leaves the queue usable after the caller recovers.
	defer clear(batch)
	for i := 0; i < n; i++ {
		task := batch[i]
		batch[i] = nil
		task()
	}
	return n, remaining
}
