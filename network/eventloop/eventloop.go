//go:build linux && amd64

package eventloop

import (
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	"gopoll/network/connection"
	"gopoll/network/handler"
	"gopoll/network/internal/conn"
	neterr "gopoll/network/internal/errors"
	"gopoll/network/option"
	"gopoll/network/poller"
	"gopoll/network/timer"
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
	wheel *timer.TimingWheel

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
	connections   map[int]handler.Connection
	owners        map[int]*conn.Conn
	conns         map[connection.ID]*conn.Conn
	connects   map[int]*connectContext
	attachments   map[int]*poller.Attachment
	handlers      map[int]handler.Handler
	fds     map[int]*fdGuard
	readBuf       []byte
	// load is the sum of pending bytes across this loop's connections,
	// maintained atomically as connections enqueue/drain writes. It feeds the
	// load-aware EventLoopGroup.Pick.
	load   atomic.Int64
	onFatal       func(error)
	waitPoller    func(*poller.Poller, int, int) ([]poller.Event, error)

	registrationRunningForTest func(*registration)
}

func New(id int, opt option.NetworkOption) *EventLoop {
	opt = opt.Normalize()
	return &EventLoop{
		id: id, opt: opt, tasks: NewTaskQueue(), wheel: timer.NewTimingWheel(opt.Timer.WheelSize),
		done: make(chan struct{}), connections: make(map[int]handler.Connection),
		owners: make(map[int]*conn.Conn), conns: make(map[connection.ID]*conn.Conn),
		connects: make(map[int]*connectContext),
		attachments: make(map[int]*poller.Attachment), handlers: make(map[int]handler.Handler),
		fds: make(map[int]*fdGuard),
		readBuf:   make([]byte, opt.Buffer.ReadBufferSize),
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

// SubmitCmd pushes a pooled Runnable command. The command must return itself to
// its pool in Run(). It is the closure-free counterpart to Submit.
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

// start initializes the poller before publishing the loop as running.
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
		// Publish the exit barrier before fatal reporting or resource cleanup.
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

// RegisterAccepted synchronously transfers fd ownership to this loop. On any
// error it closes fd, so callers must not close it after invoking this method.
func (l *EventLoop) RegisterAccepted(fd int, h handler.Handler) error {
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
		// Once running, the loop permanently owns the descriptor. A panic may
		// prevent a result, but the caller must never close loop-owned state.
		select {
		case err := <-r.result:
			return err
		default:
			return neterr.ErrClosed
		}
	}
}

func (l *EventLoop) registerAccepted(handle *fdGuard, h handler.Handler) error {
	return l.registerEstablished(handle, connection.RoleAccepted, h)
}

func (l *EventLoop) registerEstablished(handle *fdGuard, role connection.Role, h handler.Handler) error {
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
	ops := conn.Callbacks{
		Submit:         l.Submit,
		EnableWrite:    l.enableWrite,
		DisableWrite:   l.disableWrite,
		ResumeRead:     l.enableRead,
		PauseRead:    l.disableRead,
		OnPendingDelta: l.onPendingDelta,
		ScheduleTimer:  l.scheduleTimer,
		Close:          l.closeConnection,
	}
	owner := conn.New(fd, uint64(l.id), id, gen, role, ops,
		l.opt.Codec.Factory(l.opt.Buffer), l.opt)
	att := &poller.Attachment{FD: fd, UserData: owner}
	if err := l.poller.AddRead(att, l.opt.Poller.EdgeTriggered); err != nil {
		_ = handle.Close()
		return err
	}
	owner.Publish()
	l.connections[fd] = owner.Handle()
	l.owners[fd] = owner
	l.conns[id] = owner
	l.attachments[fd] = att
	l.handlers[fd] = h
	l.fds[fd] = handle
	owner.StartTimers(l.wheel.NowTick, l.wheel.After)
	h.OnOpen(owner.Handle())
	return nil
}

// lookupLocal resolves a connection by identity, validating that generation
// still matches the live owner. It is safe only when called from this loop's
// own goroutine (i.e. from within a task submitted via Submit).
func (l *EventLoop) lookupLocal(id connection.ID, generation connection.Generation) *conn.Conn {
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
	case *conn.Conn:
		l.handleConnIO(ev, ud)
	case *connectContext:
		l.handleConnectComplete(ud)
	}
}

func (l *EventLoop) handleConnIO(ev poller.Event, owner *conn.Conn) {
	if owner == nil || owner.IsClosed() {
		return
	}
	h, ok := l.handlers[ev.FD]
	if !ok {
		_ = l.closeConnection(owner, nil)
		return
	}
	if ev.Readable {
		conn.SetActiveConn(owner)
		more, err := owner.ReadAndDispatch(h, l.readBuf, l.opt.Connection.ReadBudget, l.opt.Connection.MaxPacketsPerRead, l.opt.Poller.EdgeTriggered)
		conn.ClearActiveConn()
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

// connectContext tracks a non-blocking connect in progress. It is installed as
// the poller Attachment UserData while a connect is pending so handleIO can
// distinguish connect completion from normal connection I/O.
type connectContext struct {
	fd       int
	handle   *fdGuard
	h        handler.Handler
	timer    *timer.Entry
	onResult func(handler.Connection, error)
	settled  bool
}

// RegisterConnecting registers fd for connect-completion notification. It is
// synchronous: it returns nil once the connect interest is armed, or an error
// if the loop is closing. The actual connect result is delivered asynchronously
// via onResult(handle, nil) on success or onResult(nil, err) on failure/timeout.
// timeoutTicks is in TimingWheel ticks (0 means a single tick).
func (l *EventLoop) RegisterConnecting(fd int, h handler.Handler, timeoutTicks uint64, onResult func(handler.Connection, error)) error {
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

func (l *EventLoop) registerConnecting(handle *fdGuard, h handler.Handler, timeoutTicks uint64, onResult func(handler.Connection, error)) error {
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

// RegisterDialed registers an immediately-connected fd (e.g. loopback connect
// that returned 0) as an established connection in the RoleDialed role, then
// delivers its facade via onResult. It is synchronous: it returns nil once the
// connection is registered (and onResult has been invoked on the owning loop).
func (l *EventLoop) RegisterDialed(fd int, h handler.Handler, onResult func(handler.Connection, error)) error {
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
			onResult(owner.Handle(), nil)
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

// handleConnectComplete runs when EPOLLOUT/EPOLLERR fires on a connecting fd.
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
	// Connect succeeded: tear down connect interest and re-register as an
	// established dialed connection.
	ctx.settled = true
	if ctx.timer != nil {
		l.wheel.Cancel(ctx.timer)
	}
	delete(l.connects, fd)
	delete(l.attachments, fd)
	_ = l.poller.Delete(fd)
	if err := l.registerEstablished(ctx.handle, connection.RoleDialed, ctx.h); err != nil {
		// registerEstablished closed the fd on failure.
		ctx.onResult(nil, err)
		return
	}
	owner := l.owners[fd]
	if owner == nil {
		ctx.onResult(nil, neterr.ErrClosed)
		return
	}
	ctx.onResult(owner.Handle(), nil)
}

// handleConnectTimeout runs when the connect deadline fires before completion.
func (l *EventLoop) handleConnectTimeout(ctx *connectContext) {
	if ctx.settled {
		return
	}
	l.failConnect(ctx, fmt.Errorf("connect: %w", unix.ETIMEDOUT))
}

// failConnect settles a connect context as failed and releases its resources.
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

func (l *EventLoop) enableWrite(owner *conn.Conn) error {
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

func (l *EventLoop) disableWrite(owner *conn.Conn) error {
	if owner == nil {
		return neterr.ErrClosed
	}
	fd := owner.FD()
	att := l.attachments[fd]
	if att == nil || l.owners[fd] != owner {
		return neterr.ErrClosed
	}
	// When disabling write after a flush, restore read-pause state: if the
	// connection is under read backpressure keep EPOLLIN off (ModWrite), else
	// drop back to read-only (ModRead).
	if owner.ReadPaused() {
		return l.poller.ModWrite(att, l.opt.Poller.EdgeTriggered)
	}
	return l.poller.ModRead(att, l.opt.Poller.EdgeTriggered)
}

// enableRead resumes EPOLLIN after outbound backpressure drained below the low
// watermark. It is invoked only on the owning loop.
func (l *EventLoop) enableRead(owner *conn.Conn) error {
	if owner == nil {
		return neterr.ErrClosed
	}
	fd := owner.FD()
	att := l.attachments[fd]
	if att == nil || l.owners[fd] != owner {
		return neterr.ErrClosed
	}
	// Pick the combined mode that reflects current write interest.
	if owner.WriteArmed() {
		return l.poller.ModReadWrite(att, l.opt.Poller.EdgeTriggered)
	}
	return l.poller.ModRead(att, l.opt.Poller.EdgeTriggered)
}

// disableRead pauses EPOLLIN under outbound backpressure, keeping EPOLLOUT if
// writes are pending so drains continue.
func (l *EventLoop) disableRead(owner *conn.Conn) error {
	if owner == nil {
		return neterr.ErrClosed
	}
	fd := owner.FD()
	att := l.attachments[fd]
	if att == nil || l.owners[fd] != owner {
		return neterr.ErrClosed
	}
	if owner.WriteArmed() {
		// Keep EPOLLOUT; read stays armed via ModReadWrite would also keep
		// EPOLLIN, so we must use ModWrite to drop EPOLLIN while keeping write.
		return l.poller.ModWrite(att, l.opt.Poller.EdgeTriggered)
	}
	// No pending write: fully remove interest by re-registering write-only so
	// EPOLLOUT edge events still fire when buffer frees (rare under no load).
	return l.poller.ModWrite(att, l.opt.Poller.EdgeTriggered)
}

// onPendingDelta maintains the loop's aggregate pending-byte counter for
// load-aware scheduling.
func (l *EventLoop) onPendingDelta(delta int64) {
	l.load.Add(delta)
}

// scheduleTimer arms a one-shot timer on this loop's TimingWheel.
func (l *EventLoop) scheduleTimer(_ *conn.Conn, ticks uint64, cb timer.Callback) *timer.Entry {
	return l.wheel.After(ticks, cb)
}

// PendingBytes returns the aggregate pending write bytes across this loop's
// connections. Safe to call from any goroutine.
func (l *EventLoop) PendingBytes() int64 {
	return l.load.Load()
}

func (l *EventLoop) continueRead(owner *conn.Conn) error {
	return l.Submit(func() {
		if owner == nil || owner.IsClosed() || l.owners[owner.FD()] != owner {
			return
		}
		conn.SetActiveConn(owner)
		h := l.handlers[owner.FD()]
		more, err := owner.ReadAndDispatch(h, l.readBuf, l.opt.Connection.ReadBudget, l.opt.Connection.MaxPacketsPerRead, l.opt.Poller.EdgeTriggered)
		conn.ClearActiveConn()
		if err != nil {
			_ = l.closeConnection(owner, err)
			return
		}
		if more {
			_ = l.continueRead(owner)
		}
	})
}

func (l *EventLoop) continueWrite(owner *conn.Conn) error {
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

func (l *EventLoop) closeConnection(owner *conn.Conn, cause error) error {
	if owner == nil {
		return nil
	}
	fd := owner.FD()
	if l.owners[fd] != owner {
		return nil
	}
	// Graceful drain: if the caller requested DrainClose, attempt a final flush
	// of pending writes before releasing the fd. CloseDirect must not have run
	// yet (it resets the outbound buffer).
	if owner.DrainRequested() {
		_, _ = owner.Flush(l.opt.Connection.WriteBudget)
	}
	owner.CloseDirect()
	handle := l.fds[fd]
	h := l.handlers[fd]
	delete(l.connections, fd)
	delete(l.owners, fd)
	delete(l.conns, owner.ID())
	delete(l.attachments, fd)
	delete(l.handlers, fd)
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
		h.OnClose(owner.Handle(), cause)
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
		// Drain-on-shutdown: best-effort flush pending writes before releasing
		// the fd so a graceful shutdown does not drop queued data.
		_, _ = owner.Flush(l.opt.Connection.WriteBudget)
		_ = l.closeConnection(owner, neterr.ErrClosed)
		// Defensive removal guarantees progress if any owner state is inconsistent.
		delete(l.connections, fd)
		delete(l.owners, fd)
		delete(l.conns, owner.ID())
		delete(l.attachments, fd)
		delete(l.handlers, fd)
		delete(l.fds, fd)
	}
	// Tear down any in-flight connects.
	for fd, ctx := range l.connects {
		ctx.settled = true
		delete(l.connects, fd)
		delete(l.attachments, fd)
		if l.poller != nil {
			_ = l.poller.Delete(fd)
		}
		_ = ctx.handle.Close()
		// Deliver a terminal error so the dial caller unblocks.
		if ctx.onResult != nil {
			ctx.onResult(nil, neterr.ErrClosed)
		}
	}
	for fd := range l.connections {
		handle := l.fds[fd]
		delete(l.connections, fd)
		delete(l.attachments, fd)
		delete(l.handlers, fd)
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
	if err := l.Submit(func() { result <- len(l.connections) }); err != nil {
		return 0
	}
	return <-result
}
