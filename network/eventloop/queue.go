//go:build linux && amd64

package eventloop

import (
	"sync"
	"sync/atomic"
)

// Task 是由 EventLoop 在其自己的 goroutine 上执行的工作单元
type Task func()

// Runnable 是一个池化的、无闭包的工作单元。实现使用 sync.Pool 避免
// 每次命令的分配；Run 在所属 loop 的 goroutine 上被调用
type Runnable interface {
	Run()
}

// TaskQueue 是 MPSC 任务队列：多个 goroutine 可以并发 Push，而恰好一个
// 消费者（所属 EventLoop goroutine）调用 Drain。Drain 不得并发或重入调用；
// 违反会 panic。
//
// Push 报告空到非空的转换，以便 EventLoop 可以合并 eventfd 唤醒
// （只有将队列从空翻转为非空的第一个任务需要唤醒 poller；队列已非空时
// 的后续推送由进行中或下一次 Wait 迭代排空）。
//
// Drain 提取最多 max 个任务，释放锁，然后在锁外运行任务。必须在
// 不持有锁的情况下运行任务，因为任务本身可能 Submit 新工作，
// 否则会导致死锁
//
// ⚠ 跨 ring 无 FIFO：ring（Push/func）和 cmdRing（PushCmd/池化 Runnable）
// 是两条独立环形缓冲区，Drain 在两者间的排空顺序未定义。因此不要用
// Submit(func) 作为 PushCmd 任务（如 conn.Close / conn.WritePacket，它们经
// SubmitConnTask 走 cmdRing）的执行屏障——func 屏障可能先于 cmd 任务排空。
// 要同步一个 off-loop 连接命令的完成，用回调信号（OnClose / onConnect 等），
// 而非另一条 ring 上的 func 任务。同一 ring 内（两条 func 之间，或两条
// cmd 之间）才保证 FIFO。
type TaskQueue struct {
	mu   sync.Mutex
	ring []Task
	head int
	tail int
	size int

	// cmdRing 在单独的环形缓冲区中存储池化的 Runnable 命令，使普通 func()
	// 路径保持不变，且热 Drain 迭代保持简单
	cmdRing  []Runnable
	cmdHead  int
	cmdTail  int
	cmdSize  int

	// batch 是单个消费者在锁外拥有的可复用临时空间。
	// 复用它在稳态批量大小下避免了每次 Drain 的分配
	batch    []Task
	cmdBatch []Runnable
	draining atomic.Bool
}

// NewTaskQueue 返回一个空的 TaskQueue
func NewTaskQueue() *TaskQueue { return &TaskQueue{} }

// Push 将 t 追加到队列中。当队列从空转为非空时返回 true
// （唤醒合并信号）；否则返回 false。调用方不得传入 nil t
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

// PushCmd 推送一个池化的 Runnable 命令。与 Push 类似，返回空到非空
// 的转换信号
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

// Drain 从 func 和 Runnable 两个环形缓冲区中弹出并执行最多 max 个任务。
// 如果 max <= 0，则使用默认值 256。任务在锁内拷贝出来，在锁外运行，
// 使运行中的任务可以安全地 Push/PushCmd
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

	// 提取 func() 任务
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

	// 提取 Runnable 命令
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
