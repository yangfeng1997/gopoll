//go:build linux && amd64

package server

import (
	"gopoll/network/connection"
	"encoding/binary"
	"errors"
	"net"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"gopoll/network/acceptor"
	"gopoll/network/eventloop"
	neterr "gopoll/network/errors"
	"gopoll/network/option"
	"gopoll/network/packet"
)

func testServer(h connection.EventHandler) *Server {
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = 1
	opt.Listener.Network = "tcp"
	opt.Listener.Address = "127.0.0.1:0"
	return New(opt, h)
}

func waitForAddress(t *testing.T, s *Server) net.Addr {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if addr := s.Addr(); addr != nil {
			return addr
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("listener address was not published")
	return nil
}

func TestShutdownWhileListenCreationBlockedRemainsShutdown(t *testing.T) {
	gate := make(chan struct{})
	s := testServer(connection.EventHandlerFunc(func(connection.Connection, packet.PacketView) {}))
	s.setListenGate(gate)

	listenResult := make(chan error, 1)
	go func() {
		_, err := s.Listen()
		listenResult <- err
	}()
	time.Sleep(10 * time.Millisecond)
	if err := s.Shutdown(); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	close(gate)
	if err := <-listenResult; !errors.Is(err, neterr.ErrClosed) {
		t.Fatalf("Listen error = %v, want ErrClosed", err)
	}
	if err := s.Wait(); err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if _, err := s.Listen(); !errors.Is(err, neterr.ErrInvalidOption) {
		t.Fatalf("Listen retry after Shutdown error = %v, want ErrInvalidOption", err)
	}
}

func TestListenShutdownStartingClosesQueuedConnection(t *testing.T) {
	gate := make(chan struct{})
	s := testServer(connection.EventHandlerFunc(func(connection.Connection, packet.PacketView) {}))
	s.setStartGate(gate)

	listenResult := make(chan error, 1)
	go func() {
		_, err := s.Listen()
		listenResult <- err
	}()
	addr := waitForAddress(t, s)

	client, err := net.DialTimeout("tcp", addr.String(), time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer client.Close()

	if err := s.Shutdown(); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	close(gate)
	if err := <-listenResult; !errors.Is(err, neterr.ErrClosed) {
		t.Fatalf("Listen error = %v, want ErrClosed", err)
	}
	if err := s.Wait(); err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if got := s.ActiveConnections(); got != 0 {
		t.Fatalf("active connections after Wait = %d, want 0", got)
	}
	_ = client.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := client.Read(make([]byte, 1)); err == nil {
		t.Fatal("queued startup connection remained open after Wait")
	} else if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatalf("queued startup connection was not closed: %v", err)
	}
}

func TestShutdownFromHandlerDoesNotSelfWait(t *testing.T) {
	shutdownReturned := make(chan error, 1)
	var s *Server
	s = testServer(connection.EventHandlerFunc(func(connection.Connection, packet.PacketView) {
		shutdownReturned <- s.Shutdown()
	}))
	addr, err := s.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}

	client, err := net.DialTimeout("tcp", addr.String(), time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer client.Close()
	frame := make([]byte, 6)
	binary.BigEndian.PutUint32(frame[:4], 2)
	binary.BigEndian.PutUint16(frame[4:], 1)
	if _, err := client.Write(frame); err != nil {
		t.Fatalf("Write: %v", err)
	}

	select {
	case err := <-shutdownReturned:
		if err != nil {
			t.Fatalf("handler Shutdown: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Shutdown called by handler blocked")
	}
	if err := s.Wait(); err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if got := s.ActiveConnections(); got != 0 {
		t.Fatalf("active connections after Wait = %d, want 0", got)
	}
	_ = client.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := client.Read(make([]byte, 1)); err == nil {
		t.Fatal("handler connection remained open after Wait")
	} else if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatalf("handler connection was not closed: %v", err)
	}
}

func TestFatalLoopErrorTriggersAsyncServerShutdown(t *testing.T) {
	s := testServer(connection.EventHandlerFunc(func(connection.Connection, packet.PacketView) {}))
	fatalTask := make(chan struct{})
	s.setGroup(func(opt option.NetworkOption) *eventloop.EventLoopGroup {
		g := eventloop.NewGroup(opt)
		go func() {
			<-fatalTask
			_ = g.Submit(0, func() { panic("injected loop failure") })
		}()
		return g
	})
	if _, err := s.Listen(); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	close(fatalTask)
	waitDone := make(chan error, 1)
	go func() { waitDone <- s.Wait() }()
	select {
	case err := <-waitDone:
		if err == nil {
			t.Fatal("Server.Wait error = nil after fatal loop failure")
		}
	case <-time.After(time.Second):
		t.Fatal("fatal hook did not complete asynchronous Shutdown and Wait")
	}
}

func TestAcceptorPermanentFailureTriggersShutdownAndWaitError(t *testing.T) {
	s := testServer(connection.EventHandlerFunc(func(connection.Connection, packet.PacketView) {}))
	s.setAcceptor(func(fd int, onAccept acceptor.OnAccept, opt option.ListenerOption, onFatal acceptor.OnFatal) *acceptor.Acceptor {
		return acceptor.NewWithDeps(fd, onAccept, onFatal, opt, acceptor.Deps{
			Accept: func(int, int) (int, unix.Sockaddr, error) { return -1, nil, unix.EBADF },
		})
	})
	if _, err := s.Listen(); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	client, err := net.DialTimeout("tcp", s.Addr().String(), time.Second)
	if err == nil {
		_ = client.Close()
	}
	waitDone := make(chan error, 1)
	go func() { waitDone <- s.Wait() }()
	select {
	case err := <-waitDone:
		if err == nil || (!errors.Is(err, unix.EBADF) && !errors.Is(err, unix.EINVAL)) {
			t.Fatalf("Wait = %v, want terminal accept error", err)
		}
	case <-time.After(time.Second):
		t.Fatal("acceptor fatal did not asynchronously complete Shutdown/Wait")
	}
}

func TestListenFailureCanRetry(t *testing.T) {
	opt := option.DefaultNetworkOption().Normalize()
	opt.Listener.Network = "invalid"
	s := New(opt, connection.EventHandlerFunc(func(connection.Connection, packet.PacketView) {}))
	if _, err := s.Listen(); !errors.Is(err, neterr.ErrInvalidOption) {
		t.Fatalf("first Listen error = %v, want ErrInvalidOption", err)
	}
	if _, err := s.Listen(); !errors.Is(err, neterr.ErrInvalidOption) {
		t.Fatalf("retry Listen error = %v, want ErrInvalidOption", err)
	}
	if err := s.Shutdown(); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := s.Wait(); err != nil {
		t.Fatalf("Wait: %v", err)
	}
}

// Test-only seams that install deterministic gates/hooks on the server. These
// are unexported so they do not appear in the public API surface (the api
// contract test forbids exported ForTest symbols).
func (s *Server) setListenGate(gate <-chan struct{}) { s.listenGateForTest = gate }
func (s *Server) setStartGate(gate <-chan struct{})  { s.startGateForTest = gate }
func (s *Server) setGroup(fn func(option.NetworkOption) *eventloop.EventLoopGroup) {
	s.groupForTest = fn
}
func (s *Server) setAcceptor(fn func(int, acceptor.OnAccept, option.ListenerOption, acceptor.OnFatal) *acceptor.Acceptor) {
	s.acceptorForTest = fn
}
