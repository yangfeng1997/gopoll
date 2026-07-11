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

// OnAccept 被 Acceptor 循环为每个接受的客户端 fd 调用。fd 是非阻塞且
// close-on-exec 的（来自 accept4 标志）。fd 的所有权转移给回调；
// 回调必须在每条返回路径上关闭或以其他方式消费它
type OnAccept func(fd int, sa unix.Sockaddr) error

type OnFatal func(error)

// AcceptFunc 是 Acceptor 使用的 accept(2) 系统调用的签名。导出此类型以便
// 确定性测试可以注入故障 accept
type AcceptFunc func(int, int) (int, unix.Sockaddr, error)

// Config 承载 Acceptor 的接线配置。OnFatal 是 Reactor 使用的
// 终止错误钩子；Accept（nil 默认 accept4）和重试退避边界由故障注入
// 测试使用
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
	// createEventfd 是用于 eventfd 创建失败的测试接缝。替换它的测试
	// 不能并行运行，且必须在返回前恢复它
	createEventfd = unix.Eventfd
)

func newEventfd() (int, error) {
	createEventfdMu.RLock()
	defer createEventfdMu.RUnlock()
	return createEventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
}

// Acceptor 针对监听 socket fd 运行一个 accept 循环。它使用
// accept4(SOCK_NONBLOCK|SOCK_CLOEXEC)，当没有待处理连接时，
// 在监听 fd 和内部 eventfd 上通过 poll(2) 阻塞等待。
//
// 一个 Reactor 拥有一个 Acceptor，并将每个已接受的 fd 传递给 EventLoop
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

	// 实例本地测试接缝允许确定性生命周期测试
	wakeFD            func(int)
	closeFD           func(int) error
	accept            AcceptFunc
	retryBase         time.Duration
	retryMax          time.Duration
	beforeAccept      func()
	beforeAcceptError func(error)
	terminalErr       error
}

// New 创建一个绑定到 listenFD 的 Acceptor。Listener 拥有 listenFD
func New(listenFD int, onAccept OnAccept, opt option.ListenerOption) *Acceptor {
	return NewWithConfig(listenFD, onAccept, opt, Config{})
}

// NewWithConfig 通过 OnFatal 报告终止性 accept 循环失败，且不在持有
// Acceptor 锁时回调。Config.Accept（nil 默认 accept4）和重试退避边界
// 支持确定性故障注入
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

// Start 创建唤醒 eventfd 并启动 accept 循环。Start 只能尝试一次，
// 包括创建失败之后；原始 eventfd 错误会原样返回以便拥有者清理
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

// Stop 建立停止请求，然后等待 accept 循环的完成边界。accept 循环
// goroutine 自身会在派发任何致命回调之前发布该边界，因此回调代码
// 可以调用 Stop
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

// Wait 等待循环终止和任何终止回调。正常 Stop 没有回调，
// 在循环完成边界后立即返回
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
		// 所有权转移给 onAccept。它必须消费 fd，即使出错也不例外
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
	// TCP_NODELAY 和 SO_KEEPALIVE 仅适用于 TCP；UDS 则跳过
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
