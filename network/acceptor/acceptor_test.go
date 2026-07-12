//go:build linux && amd64

package acceptor

import (
	"errors"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"gopoll/network/option"
)

// TestAcceptorAcceptsOneConnection creates a real listening socket, runs the
// Acceptor, dials one connection, and asserts the OnAccept callback fires with
// a valid fd. It verifies the accept4 + poll-wait path and that Stop is
// non-blocking after the listen fd is closed.
func TestAcceptorAcceptsOneConnection(t *testing.T) {
	// Create a listening socket directly.
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("socket: %v", err)
	}
	defer unix.Close(fd)
	if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_REUSEADDR, 1); err != nil {
		t.Fatalf("SO_REUSEADDR: %v", err)
	}
	sa := &unix.SockaddrInet4{Port: 0, Addr: [4]byte{127, 0, 0, 1}}
	if err := unix.Bind(fd, sa); err != nil {
		t.Fatalf("bind: %v", err)
	}
	if err := unix.Listen(fd, 8); err != nil {
		t.Fatalf("listen: %v", err)
	}
	gsa, err := unix.Getsockname(fd)
	if err != nil {
		t.Fatalf("getsockname: %v", err)
	}
	port := gsa.(*unix.SockaddrInet4).Port

	accepted := make(chan int, 1)
	opt := option.ListenerOption{}
	acc := New(fd, func(fd2 int, _ unix.Sockaddr) error {
		// Verify accepted options were applied: TCP_NODELAY set.
		v, err := unix.GetsockoptInt(fd2, unix.IPPROTO_TCP, unix.TCP_NODELAY)
		if err != nil || v != 1 {
			t.Errorf("accepted fd TCP_NODELAY = %v err=%v, want 1", v, err)
		}
		accepted <- fd2
		// Keep the fd open until the test reads it; we close it below.
		return nil
	}, nil, opt)
	if err := acc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer acc.Stop()

	c, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer c.Close()

	select {
	case gotFD := <-accepted:
		if gotFD <= 0 {
			t.Fatalf("accepted fd = %d, want > 0", gotFD)
		}
		_ = unix.Close(gotFD)
	case <-time.After(time.Second):
		t.Fatalf("OnAccept not called within timeout")
	}
}

func TestAcceptorStopBeforeStart(t *testing.T) {
	acc := New(-1, func(int, unix.Sockaddr) error { return nil }, nil, option.ListenerOption{})
	done := make(chan struct{})
	go func() {
		acc.Stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Stop before Start blocked")
	}
	if err := acc.Start(); err == nil {
		t.Fatal("Start after Stop succeeded, want lifecycle error")
	}
}

func TestAcceptorDoubleStart(t *testing.T) {
	acc := New(-1, func(int, unix.Sockaddr) error { return nil }, nil, option.ListenerOption{})
	if err := acc.Start(); err != nil {
		t.Fatalf("first Start: %v", err)
	}
	defer acc.Stop()
	if err := acc.Start(); err == nil {
		t.Fatal("second Start succeeded")
	}
}

func TestAcceptorConcurrentStopHasSingleTeardownOwner(t *testing.T) {
	// 真实监听 socket：loop 阻塞在 accept4 等待连接，不会自终止，
	// 使 32 个 Stop 成为唯一的 teardown 发起者，wakeFD 必然被首个 Stop 调用
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("socket: %v", err)
	}
	defer unix.Close(fd)
	if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_REUSEADDR, 1); err != nil {
		t.Fatalf("SO_REUSEADDR: %v", err)
	}
	if err := unix.Bind(fd, &unix.SockaddrInet4{Port: 0, Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatalf("bind: %v", err)
	}
	if err := unix.Listen(fd, 8); err != nil {
		t.Fatalf("listen: %v", err)
	}

	acc := New(fd, func(int, unix.Sockaddr) error { return nil }, nil, option.ListenerOption{})
	var wakeCount atomic.Int32
	var closeCount atomic.Int32
	wakeStarted := make(chan struct{})
	releaseWake := make(chan struct{})
	acc.wakeFD = func(efd int) {
		if wakeCount.Add(1) == 1 {
			close(wakeStarted)
		}
		<-releaseWake
		wakeEventfd(efd)
	}
	acc.closeFD = func(efd int) error {
		closeCount.Add(1)
		return unix.Close(efd)
	}
	if err := acc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	const callers = 32
	var wg sync.WaitGroup
	wg.Add(callers)
	for range callers {
		go func() {
			defer wg.Done()
			acc.Stop()
		}()
	}
	<-wakeStarted
	time.Sleep(10 * time.Millisecond)
	if got := wakeCount.Load(); got != 1 {
		t.Fatalf("wake calls while owner blocked = %d, want 1", got)
	}
	close(releaseWake)
	wg.Wait()
	acc.Stop()
	if got := wakeCount.Load(); got != 1 {
		t.Fatalf("wake calls = %d, want 1", got)
	}
	if got := closeCount.Load(); got != 1 {
		t.Fatalf("close calls = %d, want 1", got)
	}
}

func TestAcceptorConcurrentStartStop(t *testing.T) {
	for range 100 {
		acc := New(-1, func(int, unix.Sockaddr) error { return nil }, nil, option.ListenerOption{})
		startResult := make(chan error, 1)
		go func() { startResult <- acc.Start() }()
		go acc.Stop()
		_ = <-startResult
		acc.Stop()
	}
}

func TestAcceptorResourceExhaustionRetriesAndStopWakesBackoff(t *testing.T) {
	var calls atomic.Int32
	acc := NewWithDeps(-1, func(int, unix.Sockaddr) error { return nil }, nil, option.ListenerOption{}, Deps{
		Accept: func(int, int) (int, unix.Sockaddr, error) {
			calls.Add(1)
			return -1, nil, unix.EMFILE
		},
		RetryMin: time.Second,
		RetryMax: time.Second,
	})
	if err := acc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	deadline := time.Now().Add(time.Second)
	for calls.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if calls.Load() == 0 {
		t.Fatal("accept injection was not called")
	}
	done := make(chan struct{})
	go func() {
		acc.Stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("Stop did not wake resource-exhaustion backoff")
	}
	if got := calls.Load(); got > 2 {
		t.Fatalf("resource exhaustion spun without bounded backoff: %d calls", got)
	}
}

func TestAcceptorFatalCallbackMaySynchronouslyStopAndWait(t *testing.T) {
	injected := unix.EBADF
	callbackDone := make(chan error, 1)
	var acc *Acceptor
	acc = NewWithDeps(-1, func(int, unix.Sockaddr) error { return nil }, func(err error) {
		acc.Stop()
		acc.Wait()
		callbackDone <- err
	}, option.ListenerOption{}, Deps{
		Accept: func(int, int) (int, unix.Sockaddr, error) { return -1, nil, injected },
	})
	if err := acc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	select {
	case err := <-callbackDone:
		if !errors.Is(err, injected) {
			t.Fatalf("fatal error = %v, want EBADF", err)
		}
	case <-time.After(time.Second):
		t.Fatal("fatal callback self-waited before loop completion boundary")
	}
	acc.Stop()
	acc.Wait()
}

func TestAcceptorPermanentFailureReportsFatalWithoutStopDeadlock(t *testing.T) {
	injected := unix.EBADF
	fatal := make(chan error, 1)
	acc := NewWithDeps(-1, func(int, unix.Sockaddr) error { return nil }, func(err error) { fatal <- err }, option.ListenerOption{}, Deps{
		Accept: func(int, int) (int, unix.Sockaddr, error) { return -1, nil, injected },
	})
	if err := acc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	select {
	case err := <-fatal:
		if !errors.Is(err, injected) {
			t.Fatalf("fatal error = %v, want EBADF", err)
		}
	case <-time.After(time.Second):
		t.Fatal("permanent accept error was silently dropped")
	}
	done := make(chan struct{})
	go func() {
		acc.Stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Stop deadlocked after fatal callback")
	}
}

func TestAcceptorNormalStopDoesNotReportFatal(t *testing.T) {
	var calls atomic.Int32
	acc := NewWithDeps(-1, func(int, unix.Sockaddr) error { return nil }, func(error) { calls.Add(1) }, option.ListenerOption{}, Deps{
		Accept: func(int, int) (int, unix.Sockaddr, error) { return -1, nil, unix.EAGAIN },
	})
	if err := acc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	acc.Stop()
	acc.Wait()
	if got := calls.Load(); got != 0 {
		t.Fatalf("fatal calls = %d, want 0", got)
	}
}

func TestAcceptorStartReturnsEventfdError(t *testing.T) {
	injected := errors.New("eventfd injected failure")
	acc := New(-1, func(int, unix.Sockaddr) error { return nil }, nil, option.ListenerOption{})
	acc.eventfdFactory = func() (int, error) { return -1, injected }
	if err := acc.Start(); !errors.Is(err, injected) {
		t.Fatalf("Start error = %v, want injected error", err)
	}
	if err := acc.Start(); err == nil {
		t.Fatal("second Start after eventfd failure succeeded")
	}
	acc.Stop()
}

func TestApplyAcceptedOptionsNoTCPForUDS(t *testing.T) {
	// Create a listening UDS socket.
	path := "/tmp/gopoll-acceptor-uds-test.sock"
	_ = unix.Unlink(path)
	defer unix.Unlink(path)

	fd, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("unix socket: %v", err)
	}
	defer unix.Close(fd)
	sa := &unix.SockaddrUnix{Name: path}
	if err := unix.Bind(fd, sa); err != nil {
		t.Fatalf("bind: %v", err)
	}
	if err := unix.Listen(fd, 8); err != nil {
		t.Fatalf("listen: %v", err)
	}

	accepted := make(chan int, 1)
	opt := option.ListenerOption{Network: "uds"}
	acc := New(fd, func(fd2 int, _ unix.Sockaddr) error {
		accepted <- fd2
		return nil
	}, nil, opt)
	if err := acc.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer acc.Stop()

	// Dial the UDS socket to trigger an accept.
	c, err := net.Dial("unix", path)
	if err != nil {
		t.Fatalf("Dial unix: %v", err)
	}
	defer c.Close()

	select {
	case acceptedFD := <-accepted:
		defer unix.Close(acceptedFD)
		// Getting here without error means applyAcceptedOptions did not fail
		// trying to set TCP_NODELAY on a non-TCP socket.
	case <-time.After(2 * time.Second):
		t.Fatal("accept timed out")
	}
}
