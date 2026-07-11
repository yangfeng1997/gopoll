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

// connCmdPool 复用 connCommand 对象，使 SubmitConn 推送为无闭包方式。
// 每个命令在 Run() 后归还池中
var connCmdPool = sync.Pool{New: func() any { return &connCommand{} }}

// connCommand 将连接任务（查找+调用）携带到所属 loop 的任务队列中，
// 无需堆分配闭包。它是池化的
type connCommand struct {
	loop *EventLoop
	id   connection.ID
	gen  connection.Generation
	task func(*conn.Conn)
}

// Run 执行身份校验查找并调用命令。然后将自身归还池中，以便底层内存复用
func (c *connCommand) Run() {
	owner := c.loop.lookupLocal(c.id, c.gen)
	if owner == nil {
		return
	}
	c.task(owner)
	c.task = nil // 释放捕获的引用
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

// Pick 为新连接选择一个 EventLoop。它是负载感知的：在配置的 loop 中，
// 选择聚合待发送写入字节数最低的（发送压力的代理），平局时通过轮询打破，
// 使无负载时连接仍然均匀分布。结果为 nil 表示该组没有 loop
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

// TotalPending 返回所有 loop 的聚合待发送写入字节数，用于运行时级别的
// 反压准入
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

// SubmitConn 实现 conn.ConnRouter，将连接命令路由到其所属 loop，
// 如果 generation 已过期则静默丢弃。底层的 loop.SubmitCmd 路径使用
// 池化的 connCommand 对象避免每次调用的闭包分配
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

	// 在停止或等待 loop 拥有的资源时不持有 Group 锁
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

// Stop 发起所有 loop 的停止，且绝不等待它们的 goroutine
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
