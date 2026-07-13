//go:build linux && amd64

package eventloop

import (
	"gopoll/network/timer"
	"errors"
	"fmt"
	"gopoll/network/connection"
	neterr "gopoll/network/errors"
	"gopoll/network/option"
	"gopoll/network/poller"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

var (
	pollerOpenMu sync.RWMutex
	pollerOpen   = poller.Open
)

func openPoller(maxEvents int, tick time.Duration) (*poller.Poller, error) {
	pollerOpenMu.RLock()
	defer pollerOpenMu.RUnlock()
	return pollerOpen(maxEvents, tick)
}

type EventLoop struct {
	id    int
	opt   option.NetworkOption
	tasks *TaskQueue
	wheel *timer.Timer

	mu      sync.Mutex
	poller  *poller.Poller
	started bool
	running bool
	stopped bool
	done    chan struct{}
	runErr  error

	stopRequested atomic.Bool
	exiting       atomic.Bool
	nextID        uint64
	owners        map[int]*connection.Conn
	conns         map[connection.ID]*connection.Conn
	connects      map[int]*connectContext
	attachments   map[int]*poller.Attachment
	fds           map[int]*fdGuard
	readBuf       []byte
	// load 是此 loop 所有连接的待发送字节总和，在连接入队/排空写入时
	// 原子更新。它为负载感知的 EventLoopGroup.Pick 提供数据
	load       atomic.Int64
	onFatal    func(error)
	waitPoller func(*poller.Poller, int, int) ([]poller.Event, error)

	registrationRunningForTest func(*registration)
}

func New(id int, opt option.NetworkOption) *EventLoop {
	opt = opt.Normalize()
	return &EventLoop{
		id: id, opt: opt, tasks: NewTaskQueue(), wheel: timer.NewTimer(opt.Timer.WheelSize),
		done:        make(chan struct{}),
		owners:      make(map[int]*connection.Conn), conns: make(map[connection.ID]*connection.Conn),
		connects:    make(map[int]*connectContext),
		attachments: make(map[int]*poller.Attachment),
		fds:         make(map[int]*fdGuard),
		readBuf:     make([]byte, opt.Buffer.ReadBufferSize),
		waitPoller: func(p *poller.Poller, max, timeoutMS int) ([]poller.Event, error) {
			return p.WaitTimeout(max, timeoutMS)
		},
	}
}

func (l *EventLoop) ID() int { return l.id }

func (l *EventLoop) setFatalHook(fn func(error)) {
	l.mu.Lock()
	l.onFatal = fn
	l.mu.Unlock()
}

func (l *EventLoop) Submit(fn func()) error {
	if fn == nil {
		return neterr.ErrInvalidOption
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped || l.exiting.Load() || l.stopRequested.Load() {
		return neterr.ErrClosed
	}
	becameNonEmpty := l.tasks.Push(fn)
	if becameNonEmpty && l.poller != nil {
		return l.poller.Wakeup()
	}
	return nil
}

// SubmitCmd 推送一个池化的 Runnable 命令。该命令必须在 Run() 中将自身归还
// 给其池。它是 Submit 的无闭包对应版本
func (l *EventLoop) SubmitCmd(r Runnable) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped || l.exiting.Load() || l.stopRequested.Load() {
		return neterr.ErrClosed
	}
	becameNonEmpty := l.tasks.PushCmd(r)
	if becameNonEmpty && l.poller != nil {
		return l.poller.Wakeup()
	}
	return nil
}

// submitConnTask 将一条连接命令以池化、零闭包分配的方式提交到本 loop。
// Run 时 connCommand.Run 通过 lookupLocal(id, gen) 校验身份后执行 task，
// generation 不匹配（fd/slot 已复用或连接已关闭）则静默丢弃。
// 它实现 connection.ConnRouter 的 conn 专用提交语义，经 Callbacks 注入 Conn
func (l *EventLoop) submitConnTask(id connection.ID, gen connection.Generation, task func(*connection.Conn)) error {
	cmd := connCmdPool.Get().(*connCommand)
	*cmd = connCommand{loop: l, id: id, gen: gen, task: task}
	return l.SubmitCmd(cmd)
}

// start 在将 loop 发布为运行中之前初始化 poller
func (l *EventLoop) start() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.started || l.stopped {
		return neterr.ErrInvalidOption
	}
	p, err := openPoller(l.opt.Poller.MaxEvents, l.opt.Timer.Tick)
	if err != nil {
		return err
	}
	l.poller = p
	l.started = true
	return nil
}

func (l *EventLoop) Run() (err error) {
	l.mu.Lock()
	if !l.started || l.poller == nil || l.running || l.stopped {
		l.mu.Unlock()
		return fmt.Errorf("eventloop: %w: loop not startable", neterr.ErrInvalidOption)
	}
	l.running = true
	l.mu.Unlock()
	if l.opt.EventLoop.LockOSThread {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
	}
	defer func() {
		// 在 fatal 上报或资源清理之前发布退出屏障
		l.mu.Lock()
		l.exiting.Store(true)
		l.stopRequested.Store(true)
		fatalHook := l.onFatal
		l.mu.Unlock()
		if recovered := recover(); recovered != nil {
			err = errors.Join(err, fmt.Errorf("eventloop %d task panic: %v", l.id, recovered))
		}
		if err != nil && fatalHook != nil {
			func() {
				defer func() {
					if recovered := recover(); recovered != nil {
						err = errors.Join(err, fmt.Errorf("eventloop %d fatal hook panic: %v", l.id, recovered))
					}
				}()
				fatalHook(err)
			}()
		}
		l.cleanup()
		l.mu.Lock()
		l.runErr = err
		l.running = false
		l.stopped = true
		close(l.done)
		l.mu.Unlock()
	}()

	remaining := true
	for !l.stopRequested.Load() {
		timeout := -1
		if remaining {
			timeout = 0
		}
		events, waitErr := l.waitPoller(l.poller, l.opt.Poller.MaxEvents, timeout)
		if waitErr != nil {
			return waitErr
		}
		for _, ev := range events {
			switch ev.Kind {
			case poller.EventTimer:
				expirations := ev.Expirations
				if expirations == 0 {
					expirations = 1
				}
				for range expirations {
					l.wheel.Advance()
				}
			case poller.EventIO:
				l.handleIO(ev)
			}
			if l.stopRequested.Load() {
				break
			}
		}
		_, remaining = l.tasks.Drain(l.opt.Poller.MaxTasksPerTick)
	}
	return nil
}

func (l *EventLoop) Stop() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped || l.stopRequested.Load() {
		return nil
	}
	l.stopRequested.Store(true)
	l.exiting.Store(true)
	if !l.started {
		l.stopped = true
		close(l.done)
		return nil
	}
	if l.poller != nil {
		return l.poller.Wakeup()
	}
	return nil
}

func (l *EventLoop) Wait() error {
	<-l.done
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.runErr
}

const (
	registrationPending int32 = iota
	registrationRunning
	registrationCancelled
)

type fdGuard struct {
	fd     int
	closed atomic.Bool
}

func (h *fdGuard) Close() error {
	if h == nil || !h.closed.CompareAndSwap(false, true) {
		return nil
	}
	err := unix.Close(h.fd)
	if errors.Is(err, unix.EBADF) {
		return nil
	}
	return err
}

type registration struct {
	state  atomic.Int32
	result chan error
	handle *fdGuard
}

func (r *registration) run(fn func(*fdGuard) error) {
	if !r.state.CompareAndSwap(registrationPending, registrationRunning) {
		return
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			_ = r.handle.Close()
			panic(recovered)
		}
	}()
	r.result <- fn(r.handle)
}

func (r *registration) cancel() bool {
	if !r.state.CompareAndSwap(registrationPending, registrationCancelled) {
		return false
	}
	_ = r.handle.Close()
	return true
}

// RegisterAccepted 同步地将 fd 所有权转移给此 loop。任何错误都会关闭 fd，
// 因此调用方在调用此方法后不得再关闭它
func (l *EventLoop) RegisterAccepted(fd int, h connection.EventHandler) error {
	r := &registration{result: make(chan error, 1), handle: &fdGuard{fd: fd}}
	if err := l.Submit(func() {
		r.run(func(handle *fdGuard) error {
			if l.registrationRunningForTest != nil {
				l.registrationRunningForTest(r)
			}
			return l.registerAccepted(handle, h)
		})
	}); err != nil {
		r.cancel()
		return err
	}
	select {
	case err := <-r.result:
		return err
	case <-l.done:
		select {
		case err := <-r.result:
			return err
		default:
		}
		if r.cancel() {
			return neterr.ErrClosed
		}
		// 一旦开始运行，loop 永久拥有该描述符。panic 可能会阻止返回结果，
		// 但调用方绝不能关闭 loop 拥有的状态
		select {
		case err := <-r.result:
			return err
		default:
			return neterr.ErrClosed
		}
	}
}

func (l *EventLoop) registerAccepted(handle *fdGuard, h connection.EventHandler) error {
	return l.registerEstablished(handle, connection.RoleAccepted, h)
}

func (l *EventLoop) registerEstablished(handle *fdGuard, role connection.Role, h connection.EventHandler) error {
	fd := handle.fd
	if l.stopRequested.Load() {
		_ = handle.Close()
		return neterr.ErrClosed
	}
	if h == nil {
		_ = handle.Close()
		return neterr.ErrInvalidOption
	}
	l.nextID++
	id := connection.ID(l.nextID)
	gen := connection.Generation(l.nextID)
	ops := connection.Callbacks{
		SubmitConnTask: l.submitConnTask,
		EnableWrite:    l.enableWrite,
		DisableWrite:   l.disableWrite,
		ResumeRead:     l.enableRead,
		PauseRead:      l.disableRead,
		OnPendingDelta: l.onPendingDelta,
		ScheduleTimer:  l.scheduleTimer,
		Close:          l.closeConnection,
	}
	owner := connection.New(fd, id, gen, role, h, ops,
		l.opt.Codec.Factory(l.opt.Buffer), l.opt)
	att := &poller.Attachment{FD: fd, UserData: owner}
	if err := l.poller.AddRead(att, l.opt.Poller.EdgeTriggered); err != nil {
		_ = handle.Close()
		return err
	}
	l.owners[fd] = owner
	l.conns[id] = owner
	l.attachments[fd] = att
	l.fds[fd] = handle
	owner.StartTimers(l.wheel.NowTick, l.wheel.After)
	owner.Handler().OnOpen(owner)
	return nil
}

// lookupLocal 通过身份标识解析连接，验证 generation 仍然匹配活跃的 owner。
// 仅在从此 loop 自己的 goroutine 调用时（即从通过 Submit 提交的任务中
// 调用）才是安全的
func (l *EventLoop) lookupLocal(id connection.ID, generation connection.Generation) *connection.Conn {
	owner, ok := l.conns[id]
	if !ok || owner.Generation() != generation {
		return nil
	}
	return owner
}

func (l *EventLoop) handleIO(ev poller.Event) {
	if ev.Attachment == nil {
		return
	}
	switch ud := ev.Attachment.UserData.(type) {
	case *connection.Conn:
		l.handleConnIO(ev, ud)
	case *connectContext:
		l.handleConnectComplete(ud)
	}
}

func (l *EventLoop) handleConnIO(ev poller.Event, owner *connection.Conn) {
	if owner == nil || owner.IsClosed() {
		return
	}
	if ev.Readable {
		connection.SetActiveConn(owner)
		more, err := owner.ReadAndDispatch(l.readBuf, l.opt.Connection.ReadBudget, l.opt.Connection.MaxPacketsPerRead, l.opt.Poller.EdgeTriggered)
		connection.ClearActiveConn()
		if err != nil {
			_ = l.closeConnection(owner, err)
			return
		}
		if more {
			_ = l.continueRead(owner)
		}
	}
	if ev.Writable && !owner.IsClosed() {
		more, err := owner.Flush(l.opt.Connection.WriteBudget)
		if err != nil {
			_ = l.closeConnection(owner, err)
			return
		}
		if more {
			_ = l.continueWrite(owner)
		}
	}
	if (ev.Hangup || ev.Error) && !ev.Readable {
		_ = l.closeConnection(owner, unix.ECONNRESET)
	}
}

// connectContext 跟踪正在进行中的非阻塞连接。在连接挂起期间，它作为 poller
// Attachment 的 UserData 安装，以便 handleIO 能区分连接完成和正常连接 I/O
type connectContext struct {
	fd       int
	handle   *fdGuard
	h        connection.EventHandler
	timer    *timer.Entry
	onResult func(connection.Connection, error)
	settled  bool
}

// RegisterConnecting 为连接完成通知注册 fd。它是同步的：一旦连接兴趣
// 被设置即返回 nil，如果 loop 正在关闭则返回错误。实际的连接结果通过
// onResult(handle, nil)（成功）或 onResult(nil, err)（失败/超时）
// 异步传递。timeoutTicks 以 TimingWheel tick 为单位（0 表示单个 tick）
func (l *EventLoop) RegisterConnecting(fd int, h connection.EventHandler, timeoutTicks uint64, onResult func(connection.Connection, error)) error {
	r := &registration{result: make(chan error, 1), handle: &fdGuard{fd: fd}}
	if err := l.Submit(func() {
		r.run(func(handle *fdGuard) error {
			if l.registrationRunningForTest != nil {
				l.registrationRunningForTest(r)
			}
			return l.registerConnecting(handle, h, timeoutTicks, onResult)
		})
	}); err != nil {
		r.cancel()
		return err
	}
	select {
	case err := <-r.result:
		return err
	case <-l.done:
		select {
		case err := <-r.result:
			return err
		default:
		}
		if r.cancel() {
			return neterr.ErrClosed
		}
		select {
		case err := <-r.result:
			return err
		default:
			return neterr.ErrClosed
		}
	}
}

func (l *EventLoop) registerConnecting(handle *fdGuard, h connection.EventHandler, timeoutTicks uint64, onResult func(connection.Connection, error)) error {
	fd := handle.fd
	if l.stopRequested.Load() {
		_ = handle.Close()
		return neterr.ErrClosed
	}
	if h == nil || onResult == nil {
		_ = handle.Close()
		return neterr.ErrInvalidOption
	}
	ctx := &connectContext{
		fd:       fd,
		handle:   handle,
		h:        h,
		onResult: onResult,
	}
	att := &poller.Attachment{FD: fd, UserData: ctx}
	if err := l.poller.AddConnect(att, l.opt.Poller.EdgeTriggered); err != nil {
		_ = handle.Close()
		return err
	}
	l.connects[fd] = ctx
	l.attachments[fd] = att
	if timeoutTicks > 0 {
		ctx.timer = l.wheel.After(timeoutTicks, func() { l.handleConnectTimeout(ctx) })
	}
	return nil
}

// RegisterDialed 将一个立即可用的 fd（例如返回 0 的 loopback connect）
// 注册为 RoleDialed 角色的已建立连接，然后通过 onResult 传递其外观。
// 它是同步的：一旦连接注册完成（且 onResult 已在所属 loop 上被调用）
// 即返回 nil
func (l *EventLoop) RegisterDialed(fd int, h connection.EventHandler, onResult func(connection.Connection, error)) error {
	r := &registration{result: make(chan error, 1), handle: &fdGuard{fd: fd}}
	if err := l.Submit(func() {
		r.run(func(handle *fdGuard) error {
			if l.registrationRunningForTest != nil {
				l.registrationRunningForTest(r)
			}
			if l.stopRequested.Load() {
				_ = handle.Close()
				onResult(nil, neterr.ErrClosed)
				return neterr.ErrClosed
			}
			if err := l.registerEstablished(handle, connection.RoleDialed, h); err != nil {
				onResult(nil, err)
				return err
			}
			owner := l.owners[handle.fd]
			if owner == nil {
				onResult(nil, neterr.ErrClosed)
				return neterr.ErrClosed
			}
			onResult(owner, nil)
			return nil
		})
	}); err != nil {
		r.cancel()
		return err
	}
	select {
	case err := <-r.result:
		return err
	case <-l.done:
		select {
		case err := <-r.result:
			return err
		default:
		}
		if r.cancel() {
			return neterr.ErrClosed
		}
		select {
		case err := <-r.result:
			return err
		default:
			return neterr.ErrClosed
		}
	}
}

// handleConnectComplete 在连接 fd 上触发 EPOLLOUT/EPOLLERR 时运行
func (l *EventLoop) handleConnectComplete(ctx *connectContext) {
	if ctx.settled {
		return
	}
	fd := ctx.fd
	soe, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_ERROR)
	if err != nil {
		l.failConnect(ctx, fmt.Errorf("connect: getsockopt: %w", err))
		return
	}
	if soe != 0 {
		l.failConnect(ctx, fmt.Errorf("connect: %w", unix.Errno(soe)))
		return
	}
	// 连接成功：拆除连接兴趣并重新注册为已建立的 dialed 连接
	ctx.settled = true
	if ctx.timer != nil {
		l.wheel.Cancel(ctx.timer)
	}
	delete(l.connects, fd)
	delete(l.attachments, fd)
	_ = l.poller.Delete(fd)
	if err := l.registerEstablished(ctx.handle, connection.RoleDialed, ctx.h); err != nil {
		// registerEstablished 在失败时会关闭 fd
		ctx.onResult(nil, err)
		return
	}
	owner := l.owners[fd]
	if owner == nil {
		ctx.onResult(nil, neterr.ErrClosed)
		return
	}
	ctx.onResult(owner, nil)
}

// handleConnectTimeout 在连接超时截止时间触发但连接未完成时运行
func (l *EventLoop) handleConnectTimeout(ctx *connectContext) {
	if ctx.settled {
		return
	}
	l.failConnect(ctx, fmt.Errorf("connect: %w", unix.ETIMEDOUT))
}

// failConnect 将连接上下文标记为失败并释放其资源
func (l *EventLoop) failConnect(ctx *connectContext, cause error) {
	if ctx.settled {
		return
	}
	ctx.settled = true
	fd := ctx.fd
	delete(l.connects, fd)
	delete(l.attachments, fd)
	_ = l.poller.Delete(fd)
	_ = ctx.handle.Close()
	ctx.onResult(nil, cause)
}

func (l *EventLoop) enableWrite(owner *connection.Conn) error {
	if owner == nil {
		return neterr.ErrClosed
	}
	fd := owner.FD()
	att := l.attachments[fd]
	if att == nil || l.owners[fd] != owner {
		return neterr.ErrClosed
	}
	return l.poller.ModReadWrite(att, l.opt.Poller.EdgeTriggered)
}

func (l *EventLoop) disableWrite(owner *connection.Conn) error {
	if owner == nil {
		return neterr.ErrClosed
	}
	fd := owner.FD()
	att := l.attachments[fd]
	if att == nil || l.owners[fd] != owner {
		return neterr.ErrClosed
	}
	// 在 flush 后禁用写入时，恢复读取暂停状态：如果连接处于读反压状态，
	// 保持 EPOLLIN 关闭（ModWrite），否则回退到只读（ModRead）
	if owner.ReadPaused() {
		return l.poller.ModWrite(att, l.opt.Poller.EdgeTriggered)
	}
	return l.poller.ModRead(att, l.opt.Poller.EdgeTriggered)
}

// enableRead 在发送反压降至低水位以下后恢复 EPOLLIN。仅在所属 loop 上调用
func (l *EventLoop) enableRead(owner *connection.Conn) error {
	if owner == nil {
		return neterr.ErrClosed
	}
	fd := owner.FD()
	att := l.attachments[fd]
	if att == nil || l.owners[fd] != owner {
		return neterr.ErrClosed
	}
	// 选择反映当前写入兴趣的组合模式
	if owner.WriteArmed() {
		return l.poller.ModReadWrite(att, l.opt.Poller.EdgeTriggered)
	}
	return l.poller.ModRead(att, l.opt.Poller.EdgeTriggered)
}

// disableRead 在发送反压下暂停 EPOLLIN，如果有待发送数据则保持 EPOLLOUT，
// 以继续排空
func (l *EventLoop) disableRead(owner *connection.Conn) error {
	if owner == nil {
		return neterr.ErrClosed
	}
	fd := owner.FD()
	att := l.attachments[fd]
	if att == nil || l.owners[fd] != owner {
		return neterr.ErrClosed
	}
	if owner.WriteArmed() {
		// 保持 EPOLLOUT；通过 ModReadWrite 保持读取会同时保持 EPOLLIN，
		// 因此必须使用 ModWrite 来舍弃 EPOLLIN 同时保持写入
		return l.poller.ModWrite(att, l.opt.Poller.EdgeTriggered)
	}
	// 无待发送数据：通过重新注册为只写来完全移除兴趣，
	// 这样当缓冲区释放时 EPOLLOUT 边沿事件仍能触发（无负载情况下少见）
	return l.poller.ModWrite(att, l.opt.Poller.EdgeTriggered)
}

// onPendingDelta 维护 loop 的聚合待发送字节计数器，用于负载感知调度
func (l *EventLoop) onPendingDelta(delta int64) {
	l.load.Add(delta)
}

// scheduleTimer 在此 loop 的 TimingWheel 上设置一次性定时器
func (l *EventLoop) scheduleTimer(_ *connection.Conn, ticks uint64, cb timer.Callback) *timer.Entry {
	return l.wheel.After(ticks, cb)
}

// PendingBytes 返回此 loop 所有连接的聚合待发送写入字节数。可从任意
// goroutine 安全调用
func (l *EventLoop) PendingBytes() int64 {
	return l.load.Load()
}

func (l *EventLoop) continueRead(owner *connection.Conn) error {
	return l.Submit(func() {
		if owner == nil || owner.IsClosed() || l.owners[owner.FD()] != owner {
			return
		}
		connection.SetActiveConn(owner)
		more, err := owner.ReadAndDispatch(l.readBuf, l.opt.Connection.ReadBudget, l.opt.Connection.MaxPacketsPerRead, l.opt.Poller.EdgeTriggered)
		connection.ClearActiveConn()
		if err != nil {
			_ = l.closeConnection(owner, err)
			return
		}
		if more {
			_ = l.continueRead(owner)
		}
	})
}

func (l *EventLoop) continueWrite(owner *connection.Conn) error {
	return l.Submit(func() {
		if owner == nil || owner.IsClosed() || l.owners[owner.FD()] != owner {
			return
		}
		more, err := owner.Flush(l.opt.Connection.WriteBudget)
		if err != nil {
			_ = l.closeConnection(owner, err)
			return
		}
		if more {
			_ = l.continueWrite(owner)
		}
	})
}

func (l *EventLoop) closeConnection(owner *connection.Conn, cause error) error {
	if owner == nil {
		return nil
	}
	fd := owner.FD()
	if l.owners[fd] != owner {
		return nil
	}
	// 优雅排空：如果调用方请求了 DrainClose，在释放 fd 之前尝试最后一次
	// 刷新待发送数据。CloseDirect 此时不能已经运行（它会重置发送缓冲区）
	if owner.DrainRequested() {
		_, _ = owner.Flush(l.opt.Connection.WriteBudget)
	}
	owner.CloseDirect()
	handle := l.fds[fd]
	h := owner.Handler()
	delete(l.owners, fd)
	delete(l.conns, owner.ID())
	delete(l.attachments, fd)
	delete(l.fds, fd)
	var err error
	if l.poller != nil {
		err = l.poller.Delete(fd)
	}
	var closeErr error
	if handle != nil {
		closeErr = handle.Close()
	}
	if h != nil {
		h.OnClose(owner, cause)
	}
	if err != nil {
		return err
	}
	if closeErr != nil && !errors.Is(closeErr, unix.EBADF) {
		return closeErr
	}
	return nil
}

func (l *EventLoop) cleanup() {
	for fd, owner := range l.owners {
		// 关闭时排空：在释放 fd 之前尽力刷新待发送数据，使优雅关闭
		// 不会丢弃已排队数据
		_, _ = owner.Flush(l.opt.Connection.WriteBudget)
		_ = l.closeConnection(owner, neterr.ErrClosed)
		// 防御性删除确保在任何 owner 状态不一致时仍能推进
		delete(l.owners, fd)
		delete(l.conns, owner.ID())
		delete(l.attachments, fd)
		delete(l.fds, fd)
	}
	// 拆除所有正在进行中的连接
	for fd, ctx := range l.connects {
		ctx.settled = true
		delete(l.connects, fd)
		delete(l.attachments, fd)
		if l.poller != nil {
			_ = l.poller.Delete(fd)
		}
		_ = ctx.handle.Close()
		// 传递一个终止错误，使 dial 调用方解除阻塞
		if ctx.onResult != nil {
			ctx.onResult(nil, neterr.ErrClosed)
		}
	}
	// 兜底：处理任何残留 fd（owner 已不在但 attachment/fd 仍在的孤儿条目）
	for fd := range l.fds {
		handle := l.fds[fd]
		delete(l.attachments, fd)
		delete(l.fds, fd)
		if l.poller != nil {
			_ = l.poller.Delete(fd)
		}
		if handle != nil {
			_ = handle.Close()
		} else {
			_ = unix.Close(fd)
		}
	}
	l.mu.Lock()
	if l.poller != nil {
		_ = l.poller.Close()
		l.poller = nil
	}
	l.mu.Unlock()
}

func (l *EventLoop) ConnectionCount() int {
	result := make(chan int, 1)
	if err := l.Submit(func() { result <- len(l.owners) }); err != nil {
		return 0
	}
	return <-result
}
