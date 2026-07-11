//go:build linux && amd64

package eventloop

import (
	"errors"
	"sync"
	"sync/atomic"

	"gopoll/network/connection"
	"gopoll/network/internal/conn"
	neterr "gopoll/network/internal/errors"
	"gopoll/network/option"
)

// connCmdPool reuses connCommand objects so SubmitConn pushes are
// closure-free. Each command is returned to the pool after Run().
var connCmdPool = sync.Pool{New: func() any { return &connCommand{} }}

// connCommand carries a connection task (lookup + invoke) into the owning
// loop's task queue without a heap-allocated closure. It is pooled.
type connCommand struct {
	loop *EventLoop
	id   connection.ID
	gen  connection.Generation
	task func(*conn.Conn)
}

// Run performs the identity-checked lookup and invokes the command. It then
// returns itself to the pool so the backing memory is reused.
func (c *connCommand) Run() {
	owner := c.loop.lookupLocal(c.id, c.gen)
	if owner == nil {
		return
	}
	c.task(owner)
	c.task = nil // release captured reference
	connCmdPool.Put(c)
}

type groupState uint8

const (
	groupNew groupState = iota
	groupStarting
	groupRunning
	groupStopped
)

type EventLoopGroup struct {
	loops []*EventLoop
	next  atomic.Uint64

	mu            sync.Mutex
	state         groupState
	stopRequested bool
	startDone     chan struct{}
	onFatal       func(error)
}

func NewGroup(opt option.NetworkOption) *EventLoopGroup {
	opt = opt.Normalize()
	n := opt.EventLoop.NumEventLoop
	if n < 1 {
		n = 1
	}
	g := &EventLoopGroup{loops: make([]*EventLoop, n)}
	for i := range g.loops {
		g.loops[i] = New(i, opt)
	}
	return g
}

func (g *EventLoopGroup) Len() int { return len(g.loops) }

// Pick selects an EventLoop for a new connection. It is load-aware: among the
// configured loops it picks the one with the lowest aggregate pending write
// bytes (a proxy for outbound pressure), breaking ties by round-robin so that
// under no load connections still distribute evenly. A nil result means the
// group has no loops.
func (g *EventLoopGroup) Pick() *EventLoop {
	if len(g.loops) == 0 {
		return nil
	}
	start := int(g.next.Add(1)-1) % len(g.loops)
	best := g.loops[start]
	bestLoad := best.PendingBytes()
	for i := 1; i < len(g.loops); i++ {
		idx := (start + i) % len(g.loops)
		cand := g.loops[idx]
		if load := cand.PendingBytes(); load < bestLoad {
			best, bestLoad = cand, load
		}
	}
	return best
}

// TotalPending returns the aggregate pending write bytes across all loops,
// used for runtime-level backpressure admission.
func (g *EventLoopGroup) TotalPending() int64 {
	var total int64
	for _, l := range g.loops {
		total += l.PendingBytes()
	}
	return total
}

func (g *EventLoopGroup) Submit(loopID int, fn func()) error {
	if loopID < 0 || loopID >= len(g.loops) {
		return neterr.ErrInvalidOption
	}
	return g.loops[loopID].Submit(fn)
}

// SubmitConn implements conn.ConnRouter, routing a connection command to
// its owning loop and dropping it silently if the generation is stale. The
// underlying loop.SubmitCmd path uses pooled connCommand objects to avoid
// per-call closure allocation.
func (g *EventLoopGroup) SubmitConn(loopID uint64, id connection.ID, generation connection.Generation, task func(*conn.Conn)) error {
	idx := int(loopID)
	if idx < 0 || idx >= len(g.loops) {
		return neterr.ErrInvalidOption
	}
	loop := g.loops[idx]
	cmd := connCmdPool.Get().(*connCommand)
	*cmd = connCommand{loop: loop, id: id, gen: generation, task: task}
	return loop.SubmitCmd(cmd)
}

func (g *EventLoopGroup) SetFatalHook(fn func(error)) {
	g.mu.Lock()
	g.onFatal = fn
	loops := append([]*EventLoop(nil), g.loops...)
	g.mu.Unlock()
	for _, l := range loops {
		l.setFatalHook(fn)
	}
}

func (g *EventLoopGroup) Start() error {
	g.mu.Lock()
	if g.state != groupNew {
		g.mu.Unlock()
		return neterr.ErrInvalidOption
	}
	g.state = groupStarting
	g.startDone = make(chan struct{})
	startDone := g.startDone
	fatalHook := g.onFatal
	g.mu.Unlock()

	started := 0
	var startErr error
	for _, l := range g.loops {
		l.setFatalHook(fatalHook)
		if err := l.start(); err != nil {
			startErr = err
			break
		}
		go func(loop *EventLoop) { _ = loop.Run() }(l)
		started++
	}

	g.mu.Lock()
	rollback := startErr != nil || g.stopRequested
	if !rollback {
		g.state = groupRunning
		close(startDone)
		g.startDone = nil
		g.mu.Unlock()
		conn.SetRouter(g.SubmitConn)
		return nil
	}
	g.mu.Unlock()

	// No Group lock is held while stopping or waiting on loop-owned resources.
	var rollbackErr error
	for i := 0; i < started; i++ {
		rollbackErr = errors.Join(rollbackErr, g.loops[i].Stop())
	}
	for i := started; i < len(g.loops); i++ {
		rollbackErr = errors.Join(rollbackErr, g.loops[i].Stop())
	}
	for i := 0; i < started; i++ {
		rollbackErr = errors.Join(rollbackErr, g.loops[i].Wait())
	}

	g.mu.Lock()
	g.state = groupStopped
	close(startDone)
	g.startDone = nil
	g.mu.Unlock()
	if startErr != nil {
		return errors.Join(startErr, rollbackErr)
	}
	return errors.Join(neterr.ErrClosed, rollbackErr)
}

// Stop initiates all loop stops and never waits for their goroutines.
func (g *EventLoopGroup) Stop() error {
	g.mu.Lock()
	switch g.state {
	case groupStopped:
		g.mu.Unlock()
		return nil
	case groupStarting:
		g.stopRequested = true
		g.mu.Unlock()
		return nil
	case groupNew:
		g.state = groupStopped
	case groupRunning:
		g.state = groupStopped
	}
	loops := append([]*EventLoop(nil), g.loops...)
	g.mu.Unlock()

	var result error
	for _, l := range loops {
		result = errors.Join(result, l.Stop())
	}
	return result
}

func (g *EventLoopGroup) Wait() error {
	g.mu.Lock()
	startDone := g.startDone
	g.mu.Unlock()
	if startDone != nil {
		<-startDone
	}
	var result error
	for _, l := range g.loops {
		result = errors.Join(result, l.Wait())
	}
	return result
}

func (g *EventLoopGroup) ConnectionCounts() []int {
	counts := make([]int, len(g.loops))
	for i, l := range g.loops {
		counts[i] = l.ConnectionCount()
	}
	return counts
}
