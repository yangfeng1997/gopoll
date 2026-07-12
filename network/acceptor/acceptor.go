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

// newEventfd 是 eventfdFactory 的默认实现，创建非阻塞、close-on-exec 的 eventfd
func newEventfd() (int, error) {
	return unix.Eventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
}

// Acceptor 针对监听 fd 运行 accept4 循环，通过 poll(2) 在 listenFD+eventfd 上阻塞
// 一个 Server 拥有一个 Acceptor，每个接受的 fd 交给 EventLoop
type Acceptor struct {
	listenFD int
	onAccept OnAccept
	onFatal  OnFatal
	opt      option.ListenerOption

	mu        sync.Mutex
	state     lifecycleState
	eventfd   int
	stopDone  chan struct{}
	stopped   atomic.Bool
	stopOnce  sync.Once
	fatalOnce sync.Once
	fatalErr  error

	// 测试接缝：wakeFD/closeFD/eventfdFactory 为可直接替换的接缝（Start 前注入或运行期篡改）；
	// accept/retryMin/retryMax 为构造期接缝，经 Deps 在 NewWithDeps 时设定
	wakeFD         func(int)
	closeFD        func(int) error
	eventfdFactory func() (int, error)
	accept         func(int, int) (int, unix.Sockaddr, error) // (listenFD, flags) → (acceptedFD, sockaddr)
	retryMin       time.Duration
	retryMax       time.Duration
}

// New 创建一个绑定到 listenFD 的 Acceptor，Listener 拥有 listenFD
// onFatal 在 accept 循环遇到不可恢复错误时调用，传 nil 表示不回调
func New(listenFD int, onAccept OnAccept, onFatal OnFatal, opt option.ListenerOption) *Acceptor {
	return &Acceptor{
		listenFD:       listenFD,
		onAccept:       onAccept,
		onFatal:        onFatal,
		opt:            opt,
		eventfd:        -1,
		stopDone:       make(chan struct{}),
		wakeFD:         wakeEventfd,
		closeFD:        unix.Close,
		eventfdFactory: newEventfd,
		accept:         unix.Accept4,
		retryMin:       5 * time.Millisecond,
		retryMax:       100 * time.Millisecond,
	}
}

// Deps 携带测试接缝与可调参数，生产代码用 New 即可
type Deps struct {
	Accept   func(int, int) (int, unix.Sockaddr, error)
	RetryMin time.Duration
	RetryMax time.Duration
}

// NewWithDeps 在 New 基础上应用 Deps 中的测试接缝
func NewWithDeps(listenFD int, onAccept OnAccept, onFatal OnFatal, opt option.ListenerOption, deps Deps) *Acceptor {
	a := New(listenFD, onAccept, onFatal, opt)
	if deps.Accept != nil {
		a.accept = deps.Accept
	}
	if deps.RetryMin > 0 {
		a.retryMin = deps.RetryMin
	}
	if deps.RetryMax > 0 {
		a.retryMax = deps.RetryMax
	}
	return a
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
		a.stopOnce.Do(func() { close(a.stopDone) })
		return fmt.Errorf("%w: nil accept callback", neterr.ErrInvalidOption)
	}
	efd, err := a.eventfdFactory()
	if err != nil {
		a.state = stateStopped
		a.eventfd = -1
		a.stopped.Store(true)
		a.stopOnce.Do(func() { close(a.stopDone) })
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
		a.stopOnce.Do(func() { close(a.stopDone) })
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

// Wait 阻塞至 accept 循环退出（stopDone 关闭）。onFatal 回调异步触发且至多一次，
// 不由 Wait 等待——这是为支持 onFatal 内 reentrant 调用 Stop/Wait 的有意设计；
// 致命错误在 onFatal 内、触发上层 Shutdown 前已落盘到上层状态，故无需在此同步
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
	var fatal error
	defer func() { a.teardown(efd, fatal) }()
	backoff := a.retryMin
	for {
		if a.stopped.Load() {
			return
		}
		fd, sa, err := a.accept(a.listenFD, unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC)
		if err != nil {
			switch {
			case errors.Is(err, unix.EAGAIN), errors.Is(err, unix.EWOULDBLOCK):
				backoff = a.retryMin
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
				fatal = fmt.Errorf("acceptor: accept4: %w", err)
				return
			}
			continue
		}
		backoff = a.retryMin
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

// recordFatal 累积会在 teardown 时经 onFatal 上报的致命错误，停机后丢弃
func (a *Acceptor) recordFatal(err error) {
	if err != nil && !a.stopped.Load() {
		a.fatalErr = errors.Join(a.fatalErr, err)
	}
}

// teardown 关闭 eventfd、推进生命周期到 stopped，并按需触发 onFatal 回调
func (a *Acceptor) teardown(efd int, fatal error) {
	fatal = errors.Join(fatal, a.fatalErr)
	if efd >= 0 {
		_ = a.closeFD(efd)
	}
	a.mu.Lock()
	a.eventfd = -1
	a.state = stateStopped
	a.stopped.Store(true)
	a.stopOnce.Do(func() { close(a.stopDone) })
	a.mu.Unlock()

	if fatal == nil || a.onFatal == nil {
		return
	}
	a.fatalOnce.Do(func() {
		go func() {
			defer func() { _ = recover() }()
			a.onFatal(fatal)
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
			a.recordFatal(fmt.Errorf("acceptor: retry poll: %w", err))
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
			a.recordFatal(fmt.Errorf("acceptor: readiness poll: %w", err))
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
	if opt.Network == "uds" {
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
