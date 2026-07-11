//go:build linux && amd64

package acceptor

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	neterr "gopoll/network/internal/errors"
	"gopoll/network/option"
)

// OnAccept is invoked by the Acceptor loop for each accepted client fd. The fd
// is nonblocking and close-on-exec (from accept4 flags). Ownership of the fd
// transfers to the callback; it must close or otherwise consume it on every
// return path.
type OnAccept func(fd int, sa unix.Sockaddr) error

type OnFatal func(error)

// AcceptFunc is the signature of the accept(2) syscall used by the Acceptor. It
// is exported so deterministic tests can inject a faulting accept.
type AcceptFunc func(int, int) (int, unix.Sockaddr, error)

// Config carries Acceptor wiring. OnFatal is the terminal-error hook used by
// the Reactor; Accept (nil defaults to accept4) and the retry backoff bounds
// are used by fault-injection tests.
type Config struct {
	OnFatal   OnFatal
	Accept    AcceptFunc
	RetryBase time.Duration
	RetryMax  time.Duration
}

type lifecycleState uint8

const (
	stateNew lifecycleState = iota
	stateRunning
	stateStopping
	stateStopped
)

var (
	createEventfdMu sync.RWMutex
	// createEventfd is a test seam for eventfd creation failures. Tests replacing
	// it must not run in parallel and must restore it before returning.
	createEventfd = unix.Eventfd
)

func newEventfd() (int, error) {
	createEventfdMu.RLock()
	defer createEventfdMu.RUnlock()
	return createEventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
}

// Acceptor runs one accept loop against a listening socket fd. It uses
// accept4(SOCK_NONBLOCK|SOCK_CLOEXEC) and parks on poll(2) over the listen fd
// and an internal eventfd when no connections are pending.
//
// A Reactor owns one Acceptor and transfers each accepted fd to an EventLoop.
type Acceptor struct {
	listenFD int
	onAccept OnAccept
	onFatal  OnFatal
	opt      option.ListenerOption

	mu         sync.Mutex
	state      lifecycleState
	eventfd    int
	stopDone   chan struct{}
	fatalDone  chan struct{}
	stopped    atomic.Bool
	fatalOnce  sync.Once
	finishOnce sync.Once

	// Instance-local test seams allow deterministic lifecycle tests.
	wakeFD            func(int)
	closeFD           func(int) error
	accept            AcceptFunc
	retryBase         time.Duration
	retryMax          time.Duration
	beforeAccept      func()
	beforeAcceptError func(error)
	terminalErr       error
}

// New creates an Acceptor bound to listenFD. The Listener owns listenFD.
func New(listenFD int, onAccept OnAccept, opt option.ListenerOption) *Acceptor {
	return NewWithConfig(listenFD, onAccept, opt, Config{})
}

// NewWithConfig reports terminal accept-loop failures via OnFatal without
// calling back while holding Acceptor locks. Config.Accept (nil defaults to
// accept4) and the retry backoff bounds support deterministic fault injection.
func NewWithConfig(listenFD int, onAccept OnAccept, opt option.ListenerOption, cfg Config) *Acceptor {
	accept := cfg.Accept
	if accept == nil {
		accept = unix.Accept4
	}
	retryBase := cfg.RetryBase
	if retryBase <= 0 {
		retryBase = 5 * time.Millisecond
	}
	retryMax := cfg.RetryMax
	if retryMax < retryBase {
		retryMax = 100 * time.Millisecond
	}
	return &Acceptor{
		listenFD:  listenFD,
		onAccept:  onAccept,
		onFatal:   cfg.OnFatal,
		opt:       opt,
		eventfd:   -1,
		stopDone:  make(chan struct{}),
		fatalDone: make(chan struct{}),
		wakeFD:    wakeEventfd,
		closeFD:   unix.Close,
		accept:    accept,
		retryBase: retryBase,
		retryMax:  retryMax,
	}
}

// Start creates the wakeup eventfd and launches the accept loop. Start may be
// attempted only once, including after a creation failure; the original eventfd
// error is returned unchanged so the owner can clean up.
func (a *Acceptor) Start() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.state != stateNew {
		return fmt.Errorf("%w: acceptor already started or stopped", neterr.ErrInvalidOption)
	}
	if a.onAccept == nil {
		a.state = stateStopped
		a.stopped.Store(true)
		a.finishOnce.Do(func() { close(a.stopDone) })
		close(a.fatalDone)
		return fmt.Errorf("%w: nil accept callback", neterr.ErrInvalidOption)
	}
	efd, err := newEventfd()
	if err != nil {
		a.state = stateStopped
		a.eventfd = -1
		a.stopped.Store(true)
		a.finishOnce.Do(func() { close(a.stopDone) })
		close(a.fatalDone)
		return err
	}
	a.eventfd = efd
	a.state = stateRunning
	go a.loop(efd)
	return nil
}

// Stop establishes the stop request and then waits for the accept loop's
// completion boundary. The accept-loop goroutine itself publishes that boundary
// before any fatal callback is dispatched, so callback code may call Stop.
func (a *Acceptor) Stop() {
	a.mu.Lock()
	switch a.state {
	case stateNew:
		a.state = stateStopped
		a.stopped.Store(true)
		a.finishOnce.Do(func() { close(a.stopDone) })
		a.mu.Unlock()
		return
	case stateRunning:
		a.state = stateStopping
		a.stopped.Store(true)
		if a.eventfd >= 0 {
			a.wakeFD(a.eventfd)
		}
	}
	stopDone := a.stopDone
	a.mu.Unlock()
	<-stopDone
}

// Wait waits for loop termination and any terminal callback. Normal Stop has no
// callback and returns immediately after the loop completion boundary.
func (a *Acceptor) Wait() {
	<-a.stopDone
}

func wakeEventfd(efd int) {
	if efd < 0 {
		return
	}
	var buf [8]byte
	buf[0] = 1
	_, _ = unix.Write(efd, buf[:])
}

func (a *Acceptor) loop(efd int) {
	var terminal error
	defer func() { a.finishLoop(efd, terminal) }()
	backoff := a.retryBase
	for {
		if a.stopped.Load() {
			return
		}
		if a.beforeAccept != nil {
			a.beforeAccept()
		}
		fd, sa, err := a.accept(a.listenFD, unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC)
		if err != nil {
			if a.beforeAcceptError != nil {
				a.beforeAcceptError(err)
			}
			switch {
			case errors.Is(err, unix.EAGAIN), errors.Is(err, unix.EWOULDBLOCK):
				backoff = a.retryBase
				if !a.awaitReadable(efd) {
					return
				}
			case errors.Is(err, unix.EINTR):
				continue
			case isResourceExhaustion(err):
				if !a.awaitRetry(efd, backoff) {
					return
				}
				backoff *= 2
				if backoff > a.retryMax {
					backoff = a.retryMax
				}
			default:
				terminal = fmt.Errorf("acceptor: accept4: %w", err)
				return
			}
			continue
		}
		backoff = a.retryBase
		if err := applyAcceptedOptions(fd, a.opt); err != nil {
			_ = unix.Close(fd)
			continue
		}
		// Ownership transferred to onAccept. It must consume fd even on error.
		_ = a.onAccept(fd, sa)
	}
}

func isResourceExhaustion(err error) bool {
	return errors.Is(err, unix.EMFILE) || errors.Is(err, unix.ENFILE) ||
		errors.Is(err, unix.ENOBUFS) || errors.Is(err, unix.ENOMEM)
}

func (a *Acceptor) setTerminal(err error) {
	if err != nil && !a.stopped.Load() {
		a.terminalErr = errors.Join(a.terminalErr, err)
	}
}

func (a *Acceptor) finishLoop(efd int, terminal error) {
	terminal = errors.Join(terminal, a.terminalErr)
	if efd >= 0 {
		_ = a.closeFD(efd)
	}
	a.mu.Lock()
	a.eventfd = -1
	a.state = stateStopped
	a.stopped.Store(true)
	a.finishOnce.Do(func() { close(a.stopDone) })
	a.mu.Unlock()

	if terminal == nil || a.onFatal == nil {
		close(a.fatalDone)
		return
	}
	a.fatalOnce.Do(func() {
		go func() {
			defer close(a.fatalDone)
			defer func() { _ = recover() }()
			a.onFatal(terminal)
		}()
	})
}

func (a *Acceptor) awaitRetry(efd int, delay time.Duration) bool {
	if delay <= 0 {
		delay = time.Millisecond
	}
	pollfds := []unix.PollFd{{Fd: int32(efd), Events: unix.POLLIN}}
	for {
		if a.stopped.Load() {
			return false
		}
		n, err := unix.Poll(pollfds, int(delay.Milliseconds()))
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			a.setTerminal(fmt.Errorf("acceptor: retry poll: %w", err))
			return false
		}
		return n == 0 && !a.stopped.Load()
	}
}

func (a *Acceptor) awaitReadable(efd int) bool {
	pollfds := []unix.PollFd{
		{Fd: int32(a.listenFD), Events: unix.POLLIN},
		{Fd: int32(efd), Events: unix.POLLIN},
	}
	for {
		if a.stopped.Load() {
			return false
		}
		n, err := unix.Poll(pollfds, 1000)
		if err != nil {
			if err == unix.EINTR {
				continue
			}
			a.setTerminal(fmt.Errorf("acceptor: readiness poll: %w", err))
			return false
		}
		if n == 0 {
			continue
		}
		if pollfds[1].Revents&(unix.POLLIN|unix.POLLERR|unix.POLLNVAL) != 0 {
			return false
		}
		if pollfds[0].Revents&(unix.POLLIN|unix.POLLERR|unix.POLLNVAL) != 0 {
			return true
		}
	}
}

func applyAcceptedOptions(fd int, opt option.ListenerOption) error {
	// TCP_NODELAY and SO_KEEPALIVE are TCP-only; skip them for UDS.
	if opt.Network == "unix" || opt.Network == "unixpacket" {
		return nil
	}
	if opt.TCPNoDelay {
		if err := unix.SetsockoptInt(fd, unix.IPPROTO_TCP, unix.TCP_NODELAY, 1); err != nil {
			return fmt.Errorf("acceptor: TCP_NODELAY: %w", err)
		}
	}
	if opt.KeepAlive {
		if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_KEEPALIVE, 1); err != nil {
			return fmt.Errorf("acceptor: SO_KEEPALIVE: %w", err)
		}
	}
	return nil
}
