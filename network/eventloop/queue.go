//go:build linux && amd64

package eventloop

import (
	"sync"
	"sync/atomic"
)

// Task is a unit of work executed by an EventLoop on its own goroutine.
type Task func()

// Runnable is a pooled, closure-free unit of work. Implementations use
// sync.Pool to avoid per-command allocation; Run is invoked on the owning
// loop goroutine.
type Runnable interface {
	Run()
}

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

	// cmdRing stores pooled Runnable commands in a separate ring so the common
	// func() path is unchanged and hot Drain iteration is simple.
	cmdRing  []Runnable
	cmdHead  int
	cmdTail  int
	cmdSize  int

	// batch is reusable scratch owned by the single consumer outside the lock.
	// Reusing it avoids a per-Drain allocation at steady-state batch sizes.
	batch    []Task
	cmdBatch []Runnable
	draining atomic.Bool
}

// NewTaskQueue returns an empty TaskQueue.
func NewTaskQueue() *TaskQueue { return &TaskQueue{} }

// Push appends t to the queue. It returns true when the queue transitioned
// from empty to non-empty (the wakeup-coalescing signal); false otherwise.
// Callers must not pass a nil t.
func (q *TaskQueue) Push(t Task) bool {
	q.mu.Lock()
	wasEmpty := q.size == 0 && q.cmdSize == 0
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

// PushCmd pushes a pooled Runnable command. Like Push, it returns the
// empty-to-non-empty transition signal.
func (q *TaskQueue) PushCmd(r Runnable) bool {
	q.mu.Lock()
	wasEmpty := q.size == 0 && q.cmdSize == 0
	if q.cmdSize == len(q.cmdRing) {
		newCap := len(q.cmdRing) * 2
		if newCap < 16 {
			newCap = 16
		}
		grown := make([]Runnable, newCap)
		if q.cmdSize > 0 {
			first := min(q.cmdSize, len(q.cmdRing)-q.cmdHead)
			copy(grown, q.cmdRing[q.cmdHead:q.cmdHead+first])
			copy(grown[first:], q.cmdRing[:q.cmdSize-first])
		}
		q.cmdRing = grown
		q.cmdHead = 0
		q.cmdTail = q.cmdSize
	}
	q.cmdRing[q.cmdTail] = r
	q.cmdTail = (q.cmdTail + 1) % len(q.cmdRing)
	q.cmdSize++
	q.mu.Unlock()
	return wasEmpty
}

// Drain pops and executes up to max tasks from both the func and Runnable
// rings. If max <= 0 a default of 256 is used. Tasks are copied out under the
// lock and run outside the lock so a running task may safely Push/PushCmd.
func (q *TaskQueue) Drain(max int) (executed int, remaining bool) {
	if !q.draining.CompareAndSwap(false, true) {
		panic("eventloop: concurrent or reentrant TaskQueue.Drain")
	}
	defer q.draining.Store(false)

	if max <= 0 {
		max = 256
	}

	q.mu.Lock()
	total := q.size + q.cmdSize
	if total == 0 {
		q.mu.Unlock()
		return 0, false
	}
	n := max
	if total < n {
		n = total
	}

	// Extract func() tasks.
	fnN := n
	if fnN > q.size {
		fnN = q.size
	}
	fnBatch := q.batchFn(fnN)
	if fnN > 0 {
		first := min(fnN, len(q.ring)-q.head)
		copy(fnBatch, q.ring[q.head:q.head+first])
		copy(fnBatch[first:], q.ring[:fnN-first])
		clear(q.ring[q.head : q.head+first])
		clear(q.ring[:fnN-first])
		q.head = (q.head + fnN) % len(q.ring)
		q.size -= fnN
	}

	// Extract Runnable commands.
	cmdN := n - fnN
	if cmdN > q.cmdSize {
		cmdN = q.cmdSize
	}
	cmdBatch := q.batchCmd(cmdN)
	if cmdN > 0 {
		first := min(cmdN, len(q.cmdRing)-q.cmdHead)
		copy(cmdBatch, q.cmdRing[q.cmdHead:q.cmdHead+first])
		copy(cmdBatch[first:], q.cmdRing[:cmdN-first])
		clear(q.cmdRing[q.cmdHead : q.cmdHead+first])
		clear(q.cmdRing[:cmdN-first])
		q.cmdHead = (q.cmdHead + cmdN) % len(q.cmdRing)
		q.cmdSize -= cmdN
	}
	remaining = q.size+q.cmdSize > 0
	q.mu.Unlock()

	defer clear(fnBatch)
	defer clear(cmdBatch)
	n = fnN + cmdN
	for i := 0; i < fnN; i++ {
		task := fnBatch[i]
		fnBatch[i] = nil
		task()
	}
	for i := 0; i < cmdN; i++ {
		cmd := cmdBatch[i]
		cmdBatch[i] = nil
		cmd.Run()
	}
	return n, remaining
}

func (q *TaskQueue) batchFn(n int) []Task {
	if cap(q.batch) < n {
		q.batch = make([]Task, n)
	} else {
		q.batch = q.batch[:n]
	}
	return q.batch[:n:n]
}

func (q *TaskQueue) batchCmd(n int) []Runnable {
	if cap(q.cmdBatch) < n {
		q.cmdBatch = make([]Runnable, n)
	} else {
		q.cmdBatch = q.cmdBatch[:n]
	}
	return q.cmdBatch[:n:n]
}
