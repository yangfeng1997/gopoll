//go:build linux && amd64

package acceptor

import (
	"errors"
	"fmt"
	neterr "gopoll/network/errors"
	"gopoll/network/option"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

// OnAccept 在每次 accept 成功时调用，接收 fd 所有权
// fd 来自 accept4(SOCK_NONBLOCK|SOCK_CLOEXEC)，回调负责关闭/消费
type OnAccept func(fd int, sa unix.Sockaddr) error

type OnFatal func(error)

type lifecycleState uint8

const (
	stateNew lifecycleState = iota
	stateRunning
	stateStopping
	stateStopped
)

var (
	createEventfdMu sync.RWMutex
	// createEventfd 是 eventfd 创建的测试接缝，替换后不能并行运行且须在返回前恢复
	createEventfd = unix.Eventfd
)

func newEventfd() (int, error) {
	createEventfdMu.RLock()
	defer createEventfdMu.RUnlock()
	return createEventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
}

// Acceptor 针对监听 fd 运行 accept4 循环，通过 poll(2) 在 listenFD+eventfd 上阻塞
// 一个 Server 拥有一个 Acceptor，每个接受的 fd 交给 EventLoop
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

	wakeFD            func(int)
	closeFD           func(int) error
	accept            func(int, int) (int, unix.Sockaddr, error)
	retryBase         time.Duration
	retryMax          time.Duration
	beforeAccept      func()
	beforeAcceptError func(error)
	terminalErr       error
}

// New 创建一个绑定到 listenFD 的 Acceptor，Listener 拥有 listenFD
func New(listenFD int, onAccept OnAccept, opt option.ListenerOption) *Acceptor {
	return NewWithConfig(listenFD, onAccept, opt, Config{})
}

// Config 携带测试接缝与致命回调，生产代码用 New 即可
type Config struct {
	OnFatal           OnFatal
	WakeFD            func(int)
	CloseFD           func(int) error
	Accept            func(int, int) (int, unix.Sockaddr, error)
	RetryBase         time.Duration
	RetryMax          time.Duration
	BeforeAccept      func()
	BeforeAcceptError func(error)
}

// NewWithConfig 创建 Acceptor 并应用 Config 中的测试接缝与回调
func NewWithConfig(listenFD int, onAccept OnAccept, opt option.ListenerOption, cfg Config) *Acceptor {
	a := &Acceptor{
		listenFD:  listenFD,
		onAccept:  onAccept,
		onFatal:   cfg.OnFatal,
		opt:       opt,
		eventfd:   -1,
		stopDone:  make(chan struct{}),
		fatalDone: make(chan struct{}),
		wakeFD:    wakeEventfd,
		closeFD:   unix.Close,
		accept:    unix.Accept4,
		retryBase: 5 * time.Millisecond,
		retryMax:  100 * time.Millisecond,
	}
	if cfg.WakeFD != nil {
		a.wakeFD = cfg.WakeFD
	}
	if cfg.CloseFD != nil {
		a.closeFD = cfg.CloseFD
	}
	if cfg.Accept != nil {
		a.accept = cfg.Accept
	}
	if cfg.RetryBase > 0 {
		a.retryBase = cfg.RetryBase
	}
	if cfg.RetryMax > 0 {
		a.retryMax = cfg.RetryMax
	}
	a.beforeAccept = cfg.BeforeAccept
	a.beforeAcceptError = cfg.BeforeAcceptError
	return a
}

// SetFatal 配置致命错误回调，在 accept 循环遇到不可恢复错误时调用
func (a *Acceptor) SetFatal(fn OnFatal) {
	a.onFatal = fn
}

// Start 创建唤醒 eventfd 并启动 accept 循环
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

// Stop 停止 accept 循环并等待完成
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

// Wait 等待循环终止和终止回调完成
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
		// 所有权转移给 onAccept，回调必须消费/关闭 fd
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
	if opt.Network == "unix" || opt.Network == "unixpacket" {
		return nil
	}
	if err := unix.SetsockoptInt(fd, unix.IPPROTO_TCP, unix.TCP_NODELAY, 1); err != nil {
		return fmt.Errorf("acceptor: TCP_NODELAY: %w", err)
	}
	if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_KEEPALIVE, 1); err != nil {
		return fmt.Errorf("acceptor: SO_KEEPALIVE: %w", err)
	}
	return nil
}
